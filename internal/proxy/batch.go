package proxy

import (
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"io"
	"math"
	"net/http"
	"slices"
	"strings"

	"github.com/fluxgate/fluxgate/internal/adapter"
	"github.com/fluxgate/fluxgate/internal/auth"
	"github.com/fluxgate/fluxgate/internal/batch"
	"github.com/fluxgate/fluxgate/internal/config"
	"github.com/fluxgate/fluxgate/internal/httpapi"
	"github.com/fluxgate/fluxgate/internal/observability"
	"github.com/fluxgate/fluxgate/internal/queue"
	"github.com/fluxgate/fluxgate/internal/webhook"
)

func (s *Server) registerBatches(mux *http.ServeMux, c *config.Config, opts Options) error {
	s.config, s.batches, s.queue = c, opts.BatchStore, opts.Queue
	if s.batches == nil {
		return errors.New("batch store required")
	}
	if s.queue == nil {
		if s.services == nil || s.services.redis == nil {
			return errors.New("batch requires redis.addr")
		}
		s.queue = queue.New(s.services.redis, queue.Options{})
	}
	for pattern, handler := range map[string]http.HandlerFunc{
		"POST /v1/batches":             s.submitBatch,
		"GET /v1/batches/{id}":         s.readBatch,
		"GET /v1/batches/{id}/results": s.readBatch,
		"POST /v1/batches/{id}/cancel": s.readBatch,
	} {
		mux.HandleFunc(pattern, s.protect(func(w http.ResponseWriter, r *http.Request) {
			if !s.admit() {
				fail(w, r, adapter.NewError(503, "server_error", "draining", "Gateway is shutting down"))
				return
			}
			defer s.finish()
			handler(w, r)
		}))
	}
	return nil
}

func writeBatch(w http.ResponseWriter, r *http.Request, code int, value any) {
	observability.RequestMetrics(r.Context()).Status = code
	httpapi.WriteJSON(w, code, value)
}

func (s *Server) submitBatch(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	var in struct {
		Items      []jsontext.Value `json:"items"`
		Priority   string           `json:"priority"`
		MaxRetries *int             `json:"max_retries"`
		WebhookURL string           `json:"webhook_url"`
	}
	invalid := func(code string) {
		fail(w, r, adapter.NewError(400, "invalid_request_error", code, "Invalid batch request"))
	}
	const maxBatchBody = 32 << 20
	data, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxBatchBody))
	var tooLarge *http.MaxBytesError
	if errors.As(err, &tooLarge) {
		fail(w, r, adapter.NewError(413, "invalid_request_error", "request_too_large", "Batch exceeds 32 MiB"))
		return
	}
	models := s.snapshot.Load().models
	cfg := s.config.Batch
	if err != nil || json.Unmarshal(data, &in) != nil || len(in.Items) == 0 || len(in.Items) > cfg.MaxItems {
		invalid("invalid_items")
		return
	}
	if in.Priority == "" {
		in.Priority = "default"
	}
	if !queue.ValidPriority(in.Priority) {
		invalid("invalid_priority")
		return
	}
	retries := cfg.DefaultMaxRetries
	if in.MaxRetries != nil {
		retries = *in.MaxRetries
	}
	if retries < 1 || retries > math.MaxInt32 {
		invalid("invalid_max_retries")
		return
	}
	key := strings.TrimSpace(r.Header.Get("Idempotency-Key"))
	if len(key) > 256 || len(r.Header.Values("Idempotency-Key")) > 1 {
		invalid("invalid_idempotency_key")
		return
	}
	p, _ := auth.FromContext(ctx)
	items := make([]batch.Item, len(in.Items))
	for n, raw := range in.Items {
		var req adapter.ChatRequest
		if len(raw) > maxBody || json.Unmarshal(raw, &req) != nil || req.Stream || len(req.Messages) == 0 || !slices.Contains(models, req.Model) {
			invalid("invalid_chat_request")
			return
		}
		for _, m := range req.Messages {
			if !validMessage(m) {
				invalid("invalid_message")
				return
			}
		}
		if _, _, err := s.config.Pricing.Estimate(&req); err != nil {
			invalid("invalid_max_tokens")
			return
		}
		if !p.Allows(req.Model) {
			fail(w, r, adapter.NewError(403, "permission_error", "model_not_allowed", "Model not allowed"))
			return
		}
		items[n] = batch.Item{Model: req.Model, Request: raw}
	}
	if in.WebhookURL != "" && webhook.Validate(ctx, in.WebhookURL, cfg.AllowLoopbackWebhook) != nil {
		invalid("invalid_webhook_url")
		return
	}
	rejectBacklog := func() {
		fail(w, r, adapter.NewError(429, "rate_limit_error", "batch_backlog_exceeded", "Tenant batch backlog exceeded"))
	}
	// Replays must remain possible when the tenant is at capacity. The
	// store decides those atomically with idempotency and its final recheck.
	if cfg.MaxActiveItemsPerTenant > 0 && key == "" {
		active, err := s.batches.CountActiveItems(ctx, p.TenantID)
		if err != nil {
			fail(w, r, unavailable())
			return
		}
		if active+int64(len(items)) > int64(cfg.MaxActiveItemsPerTenant) {
			rejectBacklog()
			return
		}
	}
	b, err := s.batches.Create(ctx, batch.Batch{ActiveLimit: cfg.MaxActiveItemsPerTenant, TenantID: p.TenantID, KeyID: p.KeyID, IdempotencyKey: key,
		Priority: in.Priority, MaxRetries: retries, WebhookURL: in.WebhookURL}, items)
	if errors.Is(err, batch.ErrBacklog) {
		rejectBacklog()
		return
	}
	if err != nil {
		fail(w, r, unavailable())
		return
	}
	// Reuse the persisted parameters on duplicate submissions, including after
	// a partial Redis outage. The worker also repairs missing jobs from SQL.
	if b.CompletedAt.IsZero() {
		for n := range b.Total {
			if _, err := s.queue.Enqueue(ctx, b.Task(n), 0); err != nil {
				fail(w, r, adapter.NewError(503, "server_error", "queue_unavailable", "Batch persisted, enqueue incomplete"))
				return
			}
		}
	}
	writeBatch(w, r, http.StatusAccepted, b)
}

func validMessage(m adapter.ChatMessage) bool {
	switch m.Role {
	case "assistant":
		if len(m.Content) == 0 || m.Content.Kind() == 'n' {
			var calls struct {
				ToolCalls    []jsontext.Value `json:"tool_calls"`
				FunctionCall jsontext.Value   `json:"function_call"`
			}
			return json.Unmarshal(m.Extra, &calls) == nil && (len(calls.ToolCalls) > 0 || calls.FunctionCall.Kind() == '{')
		}
	case "user", "system", "developer", "tool", "function":
	default:
		return false
	}
	switch m.Content.Kind() {
	case '"':
		return true
	case '[':
		var parts []struct {
			Type string `json:"type"`
		}
		if json.Unmarshal(m.Content, &parts) != nil || len(parts) == 0 {
			return false
		}
		for _, part := range parts {
			if part.Type == "" {
				return false
			}
		}
		return true
	}
	return false
}

func (s *Server) readBatch(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	p, _ := auth.FromContext(ctx)
	b, err := s.batches.Get(ctx, r.PathValue("id"))
	if errors.Is(err, batch.ErrNotFound) || err == nil && b.TenantID != p.TenantID {
		fail(w, r, adapter.NewError(404, "invalid_request_error", "batch_not_found", "Batch not found"))
		return
	}
	if err != nil {
		fail(w, r, unavailable())
		return
	}
	switch r.Pattern {
	case "GET /v1/batches/{id}/results":
		items, err := s.batches.Results(ctx, b.ID)
		if err != nil {
			fail(w, r, unavailable())
			return
		}
		writeBatch(w, r, 200, map[string]any{"batch_id": b.ID, "items": items})
		return
	case "POST /v1/batches/{id}/cancel":
		var done bool
		b, done, err = s.batches.Cancel(ctx, b.ID)
		if err != nil {
			fail(w, r, unavailable())
			return
		}
		if done && b.WebhookURL != "" {
			_ = webhook.Deliver(ctx, s.batches, b, s.config)
		}
	}
	writeBatch(w, r, 200, b)
}
