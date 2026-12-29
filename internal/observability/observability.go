package observability

import (
	"context"
	"crypto/rand"
	"io"
	"log/slog"
	"net/http"
	"runtime/debug"
	"time"

	"github.com/fluxgate/fluxgate/internal/adapter"
	"github.com/fluxgate/fluxgate/internal/config"
	"github.com/fluxgate/fluxgate/internal/httpapi"
)

func NewLogger(out io.Writer, c config.LoggingConfig) *slog.Logger {
	var level slog.Level
	_ = level.UnmarshalText([]byte(c.Level)) // validated during config loading
	opts := &slog.HandlerOptions{Level: level}
	if c.Format == "text" {
		return slog.New(slog.NewTextHandler(out, opts))
	}
	return slog.New(slog.NewJSONHandler(out, opts))
}

type idKey struct{}
type metricsKey struct{}

func WithRequestID(ctx context.Context, id string) context.Context {
	return context.WithValue(ctx, idKey{}, id)
}

func RequestID(ctx context.Context) string {
	id, _ := ctx.Value(idKey{}).(string)
	return id
}

func RequestIDMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		id := r.Header.Get("X-Request-ID")
		if id == "" {
			id = rand.Text()
		}
		w.Header().Set("X-Request-ID", id)
		next.ServeHTTP(w, r.WithContext(WithRequestID(r.Context(), id)))
	})
}

// Metrics belongs to a single request handler and is read when that handler returns.
type Metrics struct {
	StreamOutputBytes      int64
	UsageEstimated         bool
	TenantID               string
	CostMicros             int64
	Status                 int
	start                  time.Time
	Stream                 bool
	Model, Upstream, Error string
	Attempts               int
	CacheStatus, Rejection string
	firstChunk             bool
	TTFT                   time.Duration
	Usage                  adapter.Usage
}

func (m *Metrics) FirstChunk()          { m.firstChunk = true; m.TTFT = time.Since(m.start) }
func (m *Metrics) StartedAt() time.Time { return m.start }

func RequestMetrics(ctx context.Context) *Metrics {
	m, _ := ctx.Value(metricsKey{}).(*Metrics)
	return m
}

type recorder struct {
	http.ResponseWriter
	status int
}

func (w *recorder) Unwrap() http.ResponseWriter { return w.ResponseWriter }
func (w *recorder) WriteHeader(code int) {
	if w.status == 0 {
		w.status = code
		w.ResponseWriter.WriteHeader(code)
	}
}
func (w *recorder) Write(p []byte) (int, error) {
	if w.status == 0 {
		w.WriteHeader(200)
	}
	return w.ResponseWriter.Write(p)
}
func (w *recorder) FlushError() error {
	if w.status == 0 {
		w.WriteHeader(200)
	}
	return http.NewResponseController(w.ResponseWriter).Flush()
}

func AccessLog(log *slog.Logger, next http.Handler) http.Handler {
	return (*Registry)(nil).AccessLog(log, next)
}

func (reg *Registry) AccessLog(log *slog.Logger, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rec := &recorder{ResponseWriter: w}
		m := &Metrics{start: time.Now(), Status: http.StatusOK}
		r = r.WithContext(context.WithValue(r.Context(), metricsKey{}, m))
		next.ServeHTTP(rec, r)
		if rec.status == 0 {
			rec.status = 200
		}
		elapsed := time.Since(m.start)
		m.Status = rec.status
		if reg != nil {
			reg.observe(r, m, elapsed)
		}
		log.InfoContext(r.Context(), "http_request",
			"trace_id", traceHTTP(r.Context(), r.Pattern, m.Status),
			"request_id", RequestID(r.Context()), "method", r.Method, "path", r.URL.Path,
			"status", rec.status, "stream", m.Stream, "model", m.Model, "upstream", m.Upstream,
			"attempts", m.Attempts, "cache_status", m.CacheStatus,
			"usage_estimated", m.UsageEstimated, "tenant_id", m.TenantID, "cost_micros", m.CostMicros,
			"ttft_ms", float64(m.TTFT)/float64(time.Millisecond), "total_ms", float64(elapsed)/float64(time.Millisecond),
			"prompt_tokens", m.Usage.PromptTokens, "completion_tokens", m.Usage.CompletionTokens,
			"total_tokens", m.Usage.TotalTokens, "error", m.Error)
	})
}

func PanicRecovery(log *slog.Logger, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer func() {
			if v := recover(); v != nil {
				log.ErrorContext(r.Context(), "panic", "request_id", RequestID(r.Context()), "panic", v, "stack", string(debug.Stack()))
				if m := RequestMetrics(r.Context()); m != nil {
					m.Error = "internal_error"
				}
				// Never append a JSON response to a committed SSE stream.
				if rec, ok := w.(*recorder); ok && rec.status != 0 {
					return
				}
				httpapi.WriteError(w, adapter.NewError(500, "server_error", "internal_error", "Internal server error"))
			}
		}()
		next.ServeHTTP(w, r)
	})
}
