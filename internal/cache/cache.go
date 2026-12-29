package cache

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"net/http"
	"strings"
	"time"

	"github.com/fluxgate/fluxgate/internal/adapter"
)

// Key returns an empty key for invalid JSON. Reorder every nested object,
// including raw vendor fields, without rounding large integer seeds to float64.
func Key(req *adapter.ChatRequest) string {
	return KeyWithTenant("", req)
}

func KeyWithTenant(tenantID string, req *adapter.ChatRequest) string {
	raw, err := json.Marshal(struct {
		Model       string                `json:"model"`
		Messages    []adapter.ChatMessage `json:"messages"`
		Temperature *float64              `json:"temperature"`
		MaxTokens   *int                  `json:"max_tokens"`
		Extra       jsontext.Value        `json:"extra"`
	}{req.Model, req.Messages, req.Temperature, req.MaxTokens, req.Extra})
	if err != nil {
		return ""
	}
	v := jsontext.Value(raw)
	if v.Format(jsontext.ReorderRawObjects(true)) != nil {
		return ""
	}
	if tenantID != "" {
		v = append(append([]byte(tenantID), 0), v...)
	}
	sum := sha256.Sum256(v)
	return hex.EncodeToString(sum[:])
}

func Eligible(req *adapter.ChatRequest, requireZero bool) bool {
	if req.Stream || directive(req.Headers, "Cache-Control", "no-cache") || directive(req.Headers, "X-FluxGate-Cache", "bypass") {
		return false
	}
	return !requireZero || (req.Temperature != nil && *req.Temperature == 0) || directive(req.Headers, "X-FluxGate-Cache", "enable")
}

func directive(h http.Header, name, want string) bool {
	for _, value := range h.Values(name) {
		for part := range strings.SplitSeq(value, ",") {
			token, _, _ := strings.Cut(part, "=")
			if strings.EqualFold(strings.TrimSpace(token), want) {
				return true
			}
		}
	}
	return false
}

// Only Data is persisted. Metadata is shared for observability during a miss.
type Result struct {
	UpstreamModel string
	Data          []byte
	Upstream      string
	Attempts      int
	Hit           bool
}

type Loader func(context.Context) (Result, error)

type Cache struct {
	store   Store
	ttl     time.Duration
	flights Group
}

func New(store Store, ttl time.Duration) *Cache { return &Cache{store: store, ttl: ttl} }

func (c *Cache) Waiters(key string) int { return c.flights.Waiters(key) }

// Do fails open on storage errors. A second lookup covers a miss that was
// preempted just before another flight published and retired.
func (c *Cache) Do(ctx context.Context, key string, fn Loader) (Result, error) {
	return c.do(ctx, key, fn, false)
}

// DoTracked keeps the owner alive until its private accounting callback has
// finished, including when another waiter outlives the initiating HTTP client.
func (c *Cache) DoTracked(ctx context.Context, key string, fn Loader) (Result, error) {
	return c.do(ctx, key, fn, true)
}

func (c *Cache) do(ctx context.Context, key string, fn Loader, track bool) (Result, error) {
	lookup := func(ctx context.Context) (Result, bool) {
		data, ok, err := c.store.Get(ctx, key)
		return Result{Data: data, Upstream: "cache", Hit: true}, ok && err == nil
	}
	if hit, ok := lookup(ctx); ok {
		return hit, nil
	}
	return c.flights.do(ctx, key, track, func(shared context.Context) (Result, error) {
		if hit, ok := lookup(shared); ok {
			return hit, nil
		}
		result, err := fn(shared)
		if err == nil && shared.Err() == nil {
			_ = c.store.Set(shared, key, result.Data, c.ttl)
		}
		return result, err
	})
}
