package openai

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/fluxgate/fluxgate/internal/adapter"
	"github.com/fluxgate/fluxgate/internal/config"
)

func TestM6MappedBodyAndInlineError(t *testing.T) {
	cfg := config.Defaults()
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var in struct {
			Model  string
			Stream bool
		}
		if err := json.NewDecoder(r.Body).Decode(&in); err != nil || in.Model != "mapped" || r.Header.Get("X-Extra") != "yes" {
			t.Error(in, err)
		}
		if in.Stream {
			io.WriteString(w, "data: {\"error\":{\"message\":\"exhausted\",\"code\":429,\"type\":\"quota\"}}\n\n")
		} else {
			io.WriteString(w, `{"choices":[]}`)
		}
	}))
	defer up.Close()
	c := New(config.UpstreamConfig{BaseURL: up.URL, Timeout: time.Second, ModelMap: map[string]string{"logical": "mapped"}, ExtraHeaders: map[string]string{"X-Extra": "yes"}}, cfg.Transport)
	defer c.CloseIdleConnections()
	req := &adapter.ChatRequest{Model: "logical", Headers: http.Header{}}
	if _, err := c.ChatCompletion(t.Context(), req); err != nil {
		t.Fatal(err)
	}
	stream, err := c.ChatCompletionStream(t.Context(), req)
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Close()
	_, err = stream.Recv(t.Context())
	var pe *adapter.ProviderError
	if !errors.As(err, &pe) || pe.Type != "quota" || pe.Code != "429" || pe.Message != "exhausted" {
		t.Fatal(err)
	}
	if req.Model != "logical" || req.Stream || len(req.Headers) != 0 {
		t.Fatal("request modified")
	}
}
