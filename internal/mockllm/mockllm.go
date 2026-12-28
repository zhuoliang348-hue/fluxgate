// Package mockllm implements a deterministic OpenAI-compatible chaos upstream.
package mockllm

import (
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"fmt"
	"net/http"
	"strconv"
	"time"

	"github.com/fluxgate/fluxgate/internal/adapter"
	"github.com/fluxgate/fluxgate/internal/httpapi"
)

type Config struct {
	Models                              []string
	TTFT, ChunkDelay                    time.Duration
	ChunkCount, Status, DropAfterChunks int
}

func DefaultConfig() Config {
	return Config{Models: []string{"mock-gpt"}, ChunkCount: 5, ChunkDelay: 80 * time.Millisecond, Status: 200}
}

func New(c Config) http.Handler {
	if len(c.Models) == 0 {
		c.Models = DefaultConfig().Models
	}
	if c.ChunkCount == 0 {
		c.ChunkCount = DefaultConfig().ChunkCount
	}
	if c.Status == 0 {
		c.Status = 200
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /v1/models", func(w http.ResponseWriter, r *http.Request) { httpapi.WriteModels(w, c.Models) })
	mux.HandleFunc("POST /v1/chat/completions", c.chat)
	return mux
}

// Config is copied per request so chaos overrides cannot bleed into other streams.
func (c *Config) override(h http.Header) error {
	for _, v := range []struct {
		key      string
		min, max int
		set      func(int)
	}{
		{"X-Mock-TTFT-Ms", 0, 600000, func(n int) { c.TTFT = time.Duration(n) * time.Millisecond }},
		{"X-Mock-Chunk-Delay-Ms", 0, 600000, func(n int) { c.ChunkDelay = time.Duration(n) * time.Millisecond }},
		{"X-Mock-Chunk-Count", 1, 100000, func(n int) { c.ChunkCount = n }},
		{"X-Mock-Status", 200, 599, func(n int) { c.Status = n }},
		{"X-Mock-Drop-After-Chunks", 0, 100000, func(n int) { c.DropAfterChunks = n }},
	} {
		if raw := h.Get(v.key); raw != "" {
			n, err := strconv.Atoi(raw)
			if err != nil || n < v.min || n > v.max {
				return fmt.Errorf("invalid %s", v.key)
			}
			v.set(n)
		}
	}
	return nil
}

func wait(ctx context.Context, d time.Duration) bool {
	if d <= 0 {
		return ctx.Err() == nil
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

func (c Config) chat(w http.ResponseWriter, r *http.Request) {
	if err := c.override(r.Header); err != nil {
		httpapi.WriteError(w, adapter.NewError(400, "invalid_request_error", "invalid_override", err.Error()))
		return
	}
	if c.Status != 200 {
		typ := "invalid_request_error"
		if c.Status == 429 {
			typ = "rate_limit_error"
		} else if c.Status >= 500 {
			typ = "server_error"
		}
		httpapi.WriteError(w, adapter.NewError(c.Status, typ, "mock_"+strconv.Itoa(c.Status), http.StatusText(c.Status)))
		return
	}
	var req adapter.ChatRequest
	if err := json.UnmarshalRead(http.MaxBytesReader(w, r.Body, 2<<20), &req); err != nil || req.Model == "" {
		httpapi.WriteError(w, adapter.NewError(400, "invalid_request_error", "invalid_body", "Invalid chat request"))
		return
	}
	if !wait(r.Context(), c.TTFT) {
		return
	}
	resp := adapter.ChatResponse{ID: "chatcmpl-mock", Object: "chat.completion", Model: req.Model, Created: time.Now().Unix()}
	usage := &adapter.Usage{PromptTokens: 3, CompletionTokens: 1, TotalTokens: 4}
	if !req.Stream {
		resp.Choices = []jsontext.Value{jsontext.Value(`{"index":0,"message":{"role":"assistant","content":"hello"},"finish_reason":"stop"}`)}
		resp.Usage = usage
		httpapi.WriteJSON(w, 200, resp)
		return
	}
	httpapi.SetSSEHeaders(w)
	resp.Object = "chat.completion.chunk"
	rc := http.NewResponseController(w)
	send := func() bool {
		data, err := json.Marshal(&resp)
		if err != nil {
			return false
		}
		_, err = fmt.Fprintf(w, "data: %s\n\n", data)
		return err == nil && rc.Flush() == nil
	}
	resp.Choices = make([]jsontext.Value, 1)
	for i := 1; i <= c.ChunkCount; i++ {
		if i > 1 && !wait(r.Context(), c.ChunkDelay) {
			return
		}
		resp.Choices[0] = jsontext.Value(`{"index":0,"delta":{"content":"hello"},"finish_reason":null}`)
		if i == c.ChunkCount {
			resp.Choices[0] = jsontext.Value(`{"index":0,"delta":{"content":"hello"},"finish_reason":"stop"}`)
		}
		if !send() {
			return
		}
		if i == c.DropAfterChunks {
			if conn, _, err := rc.Hijack(); err == nil {
				_ = conn.Close()
			}
			return
		}
	}
	if !wait(r.Context(), c.ChunkDelay) {
		return
	}
	usage.CompletionTokens = c.ChunkCount
	usage.TotalTokens = usage.PromptTokens + usage.CompletionTokens
	resp.Choices = []jsontext.Value{}
	resp.Usage = usage
	if send() {
		_, _ = fmt.Fprint(w, "data: [DONE]\n\n")
		_ = rc.Flush()
	}
}
