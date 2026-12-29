package proxy

import (
	"bytes"
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"io"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/fluxgate/fluxgate/internal/adapter"
	"github.com/fluxgate/fluxgate/internal/cache"
	"github.com/fluxgate/fluxgate/internal/circuitbreaker"
	"github.com/fluxgate/fluxgate/internal/httpapi"
	"github.com/fluxgate/fluxgate/internal/observability"
	"github.com/fluxgate/fluxgate/internal/router"
)

const maxBody = 2 << 20

func fail(w http.ResponseWriter, r *http.Request, err error) {
	e := adapter.AsProviderError(err)
	m := observability.RequestMetrics(r.Context())
	m.Error, m.Status = e.Code, e.StatusCode
	httpapi.WriteError(w, e)
}

func (s *Server) chat(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	m := observability.RequestMetrics(ctx)
	m.CacheStatus = "BYPASS"
	publish(w, m, cache.Result{})
	if !s.admit() {
		fail(w, r, adapter.NewError(503, "server_error", "draining", "Gateway is shutting down"))
		return
	}
	defer s.finish()
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxBody))
	var req adapter.ChatRequest
	var tooLarge *http.MaxBytesError
	switch {
	case errors.As(err, &tooLarge):
		fail(w, r, adapter.NewError(413, "invalid_request_error", "request_too_large", "Request exceeds 2 MiB"))
		return
	case err != nil || json.Unmarshal(body, &req) != nil:
		fail(w, r, adapter.NewError(400, "invalid_request_error", "invalid_json", "Invalid chat request JSON"))
		return
	case strings.TrimSpace(req.Model) == "" || len(req.Messages) == 0:
		fail(w, r, adapter.NewError(400, "invalid_request_error", "missing_fields", "model and messages are required"))
		return
	}
	m.Model, m.Stream = req.Model, req.Stream
	snap := s.snapshot.Load()
	bill, err := s.begin(w, r, &req)
	if err != nil {
		fail(w, r, err)
		return
	}
	if bill != nil {
		bill.reservationTTL = snap.reservationTTL
	}
	defer bill.finish(ctx, m)
	req.Headers = r.Header.Clone()
	req.Headers.Del("Authorization")
	req.Headers.Set("X-Request-ID", observability.RequestID(ctx))
	if req.Stream {
		if bill != nil {
			// Ask for the metering frame while preserving vendor options.
			opts := map[string]jsontext.Value{}
			if len(req.StreamOptions) > 0 && json.Unmarshal(req.StreamOptions, &opts) != nil {
				fail(w, r, adapter.NewError(400, "invalid_request_error", "invalid_stream_options", "Invalid stream_options"))
				return
			}
			if opts == nil {
				opts = make(map[string]jsontext.Value)
			}
			opts["include_usage"] = jsontext.Value("true")
			req.StreamOptions, err = json.Marshal(opts)
			if err != nil {
				fail(w, r, err)
				return
			}
		}
		if err := bill.reserve(ctx); err != nil {
			fail(w, r, err)
			return
		}
		result, err := snap.attempts(ctx, &req, func(lease *router.Lease, meta cache.Result) error {
			return s.forwardStream(w, r, lease, &req, meta)
		})
		if err != nil {
			publish(w, m, result)
			fail(w, r, err)
		}
		return
	}

	var key string
	if s.cache != nil && cache.Eligible(&req, s.requireZero) {
		key = cache.KeyWithTenant(m.TenantID, &req)
		if key != "" && snap.version > 0 {
			key = strconv.FormatInt(snap.version, 10) + ":" + key
		}
	}
	if key == "" {
		if err := bill.reserve(ctx); err != nil {
			fail(w, r, err)
			return
		}
		meta, response, err := snap.complete(ctx, &req)
		if bill != nil && response != nil && response.Usage != nil {
			bill.usage = *response.Usage
		}
		publish(w, m, meta)
		if err != nil {
			fail(w, r, err)
			return
		}
		if response.Usage != nil {
			m.Usage = *response.Usage
		}
		httpapi.WriteJSON(w, http.StatusOK, response)
		return
	}
	// A shared load can outlive its initiating handler. Never capture that
	// handler's ResponseWriter or mutate its request metrics in the loader.
	m.CacheStatus = "MISS"
	load := s.cache.Do
	if bill != nil {
		load = s.cache.DoTracked
	}
	result, err := load(ctx, key, func(shared context.Context) (cache.Result, error) {
		if err := bill.reserve(shared); err != nil {
			return cache.Result{}, err
		}
		meta, response, err := snap.complete(shared, &req)
		if bill != nil && response != nil && response.Usage != nil {
			bill.usage = *response.Usage
		}
		if err == nil {
			meta.Data, err = json.Marshal(response)
		}
		return meta, err
	})
	publish(w, m, result)
	if err != nil {
		fail(w, r, err)
		return
	}
	var response struct {
		Usage adapter.Usage `json:"usage"`
	}
	_ = json.Unmarshal(result.Data, &response)
	m.Usage = response.Usage
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(result.Data)
}

func publish(w http.ResponseWriter, m *observability.Metrics, result cache.Result) {
	m.Upstream, m.Attempts = result.Upstream, result.Attempts
	if result.Hit {
		m.CacheStatus = "HIT"
	}
	h := w.Header()
	h.Set("X-FluxGate-Cache", m.CacheStatus)
	h.Set("X-FluxGate-Attempts", strconv.Itoa(m.Attempts))
	h.Set("X-FluxGate-Upstream", m.Upstream)
	if result.UpstreamModel != "" {
		h.Set("X-FluxGate-Upstream-Model", result.UpstreamModel)
	}
}

func (s *routerSnapshot) complete(ctx context.Context, req *adapter.ChatRequest) (cache.Result, *adapter.ChatResponse, error) {
	meta, resp, err := s.router.Complete(ctx, req)
	return cache.Result{Upstream: meta.Upstream, UpstreamModel: meta.UpstreamModel, Attempts: meta.Attempts}, resp, err
}

func (s *routerSnapshot) attempts(ctx context.Context, req *adapter.ChatRequest, call func(*router.Lease, cache.Result) error) (cache.Result, error) {
	meta, err := s.router.Attempts(ctx, s.maxAttempts, req, func(l *router.Lease, info router.AttemptInfo) error {
		return call(l, cache.Result{Upstream: info.Upstream, UpstreamModel: info.UpstreamModel, Attempts: info.Attempts})
	})
	return cache.Result{Upstream: meta.Upstream, UpstreamModel: meta.UpstreamModel, Attempts: meta.Attempts}, err
}

func (s *Server) forwardStream(w http.ResponseWriter, r *http.Request, lease *router.Lease, req *adapter.ChatRequest, meta cache.Result) (resultErr error) {
	parent, span := observability.Upstream(r.Context(), meta.Upstream)
	defer span.End()
	defer func() { observability.SpanError(span, resultErr) }()
	ctx, cancel := context.WithCancel(parent)
	defer cancel()
	start := time.Now()
	stream, err := lease.Upstream.Provider.ChatCompletionStream(ctx, req)
	if err != nil {
		return err
	}
	closeStream := sync.OnceFunc(func() { _ = stream.Close() })
	stop := context.AfterFunc(ctx, closeStream)
	defer closeStream()
	defer stop()
	chunk, err := stream.Recv(ctx)
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if errors.Is(err, io.EOF) {
		return io.ErrUnexpectedEOF
	}
	if err != nil {
		return err
	}
	ttft := time.Since(start)
	m := observability.RequestMetrics(ctx)
	m.FirstChunk()
	publish(w, m, meta)
	httpapi.SetSSEHeaders(w)
	w.WriteHeader(http.StatusOK)
	// No error path below this point may trigger a retry or write JSON.
	outcome := circuitbreaker.OutcomeCanceled
	defer func() { lease.Finish(outcome, ttft) }()
	for {
		if u := chunk.Usage; u != nil && max(u.PromptTokens, u.CompletionTokens, u.TotalTokens) > 0 {
			m.Usage = *u
		}
		if s.writeEvent(w, chunk) != nil {
			m.Error = "write_failed"
			return nil
		}
		m.StreamOutputBytes += streamOutputBytes(chunk)
		chunk, err = stream.Recv(ctx)
		switch {
		case ctx.Err() != nil || errors.Is(err, context.Canceled):
			m.Error = "canceled"
			return nil
		case errors.Is(err, io.EOF):
			if s.writeEvent(w, nil) != nil {
				m.Error = "write_failed"
				return nil
			}
			outcome = circuitbreaker.OutcomeSuccess
			return nil
		case err != nil:
			e := adapter.AsProviderError(err)
			m.Error = e.Code
			observability.SpanError(span, err)
			outcome = circuitbreaker.OutcomeFailure
			_ = s.writeEvent(w, httpapi.ErrorBody{Error: e})
			return nil
		}
	}
}

// Count decoded UTF-8 output, excluding role, ids, indices and finish frames.
func streamOutputBytes(chunk *adapter.StreamChunk) int64 {
	var n int64
	for _, raw := range chunk.Choices {
		var choice struct {
			Delta struct {
				Content   string `json:"content"`
				Reasoning string `json:"reasoning_content"`
				ToolCalls []struct {
					Function struct {
						Name      string `json:"name"`
						Arguments string `json:"arguments"`
					} `json:"function"`
				} `json:"tool_calls"`
			} `json:"delta"`
		}
		if json.Unmarshal(raw, &choice) != nil {
			continue
		}
		d := choice.Delta
		n += int64(len(d.Content) + len(d.Reasoning))
		for _, t := range d.ToolCalls {
			n += int64(len(t.Function.Name) + len(t.Function.Arguments))
		}
	}
	return n
}

var eventBuffers = sync.Pool{New: func() any { return new(bytes.Buffer) }}

func writeEvent(w http.ResponseWriter, event any) error {
	buf := eventBuffers.Get().(*bytes.Buffer)
	buf.Reset()
	defer func() {
		if buf.Cap() <= 64<<10 {
			eventBuffers.Put(buf)
		}
	}()
	return encodeEvent(w, event, buf)
}

func writeUnpooled(w http.ResponseWriter, event any) error {
	return encodeEvent(w, event, new(bytes.Buffer))
}

func encodeEvent(w http.ResponseWriter, event any, buf *bytes.Buffer) error {
	buf.WriteString("data: ")
	if event == nil {
		buf.WriteString("[DONE]")
	} else if err := json.MarshalWrite(buf, event); err != nil {
		return err
	}
	buf.WriteString("\n\n")
	if _, err := w.Write(buf.Bytes()); err != nil {
		return err
	}
	return http.NewResponseController(w).Flush()
}
