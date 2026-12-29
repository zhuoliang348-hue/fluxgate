package proxy

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/fluxgate/fluxgate/internal/circuitbreaker"
	"github.com/fluxgate/fluxgate/internal/config"
	"github.com/fluxgate/fluxgate/internal/mockllm"
	"github.com/fluxgate/fluxgate/internal/observability"
)

const (
	chatPath      = "/v1/chat/completions"
	normalRequest = `{"model":"mock-gpt","messages":[{"role":"user","content":"hello"}]}`
	streamRequest = `{"model":"mock-gpt","messages":[{"role":"user","content":"hello"}],"stream":true}`
)

func testConfig(t testing.TB) *config.Config {
	t.Helper()
	t.Setenv("FLUXGATE_LISTEN_ADDR", "127.0.0.1:8080")
	t.Setenv("FLUXGATE_LOG_LEVEL", "info")
	cfg, err := config.Load("../../configs/gateway.example.yaml")
	if err != nil {
		t.Fatal(err)
	}
	cfg.Upstreams = cfg.Upstreams[:1] // M1 tests use one local server.
	return cfg
}

func gateway(t testing.TB, up http.Handler, log *slog.Logger) *Server {
	t.Helper()
	mock := httptest.NewServer(up)
	t.Cleanup(mock.Close)
	cfg := testConfig(t)
	cfg.Upstreams[0].BaseURL = mock.URL + "/v1"
	s, err := NewServer(cfg, log)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := s.Shutdown(context.Background()); err != nil {
			t.Error(err)
		}
	})
	return s
}

func call(s *Server, method, path, body string, headers map[string]string) *httptest.ResponseRecorder {
	r := httptest.NewRequest(method, path, strings.NewReader(body))
	for k, v := range headers {
		r.Header.Set(k, v)
	}
	w := httptest.NewRecorder()
	s.ServeHTTP(w, r)
	return w
}

func TestRoutesAndDraining(t *testing.T) {
	cfg := testConfig(t)
	cfg.Upstreams[0].Priority = 2
	u := cfg.Upstreams[0]
	u.Name = "other"
	u.Priority = 1
	u.Models = []string{"mock-gpt", "alpha"}
	cfg.Upstreams = append(cfg.Upstreams, u)
	s, err := NewServer(cfg, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	lease, err := s.snapshot.Load().router.Select("mock-gpt", nil)
	if err != nil || lease.Upstream.Config.Name != "other" {
		t.Fatal("priority ignored")
	}
	lease.Finish(circuitbreaker.OutcomeIgnored, 0)
	w := call(s, "GET", "/v1/models", "", nil)
	if w.Code != 200 || !json.Valid(w.Body.Bytes()) || strings.Count(w.Body.String(), `"object":"model"`) != 2 || !strings.Contains(w.Body.String(), `"id":"alpha"`) {
		t.Fatal(w.Body)
	}
	if call(s, "GET", "/readyz", "", nil).Code != 200 {
		t.Fatal("expected readiness")
	}
	if err := s.Shutdown(t.Context()); err != nil {
		t.Fatal(err)
	}
	if call(s, "GET", "/readyz", "", nil).Code != 503 || call(s, "GET", "/healthz", "", nil).Code != 200 || call(s, "POST", chatPath, normalRequest, nil).Code != 503 {
		t.Fatal("bad drain state")
	}
	if _, err := NewServer(&config.Config{}, slog.Default()); err == nil {
		t.Fatal("invalid config accepted")
	}
}

func TestRejectBadInput(t *testing.T) {
	s := gateway(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { t.Error("unexpected upstream call") }), slog.New(slog.DiscardHandler))
	for _, tc := range []struct {
		method, path, body string
		status             int
	}{
		{"GET", chatPath, "", 405},
		{"GET", "/missing", "", 404},
		{"POST", chatPath, strings.Repeat("x", maxBody+1), 413},
		{"POST", chatPath, "{", 400},
		{"POST", chatPath, normalRequest + "{}", 400},
		{"POST", chatPath, `{"messages":[]}`, 400},
		{"POST", chatPath, strings.Replace(normalRequest, "mock-gpt", "unknown", 1), 404},
	} {
		w := call(s, tc.method, tc.path, tc.body, nil)
		if w.Code != tc.status || !json.Valid(w.Body.Bytes()) || !strings.Contains(w.Body.String(), `"error"`) || w.Header().Get("X-Request-ID") == "" {
			t.Fatal(tc.status, w.Code, w.Body)
		}
	}
}

func TestUsageAndTiming(t *testing.T) {
	var logs bytes.Buffer
	logger := observability.NewLogger(&logs, config.LoggingConfig{Level: "info", Format: "json"})
	s := gateway(t, mockllm.New(mockllm.Config{TTFT: 15 * time.Millisecond, ChunkDelay: 10 * time.Millisecond, ChunkCount: 2}), logger)
	for _, body := range []string{normalRequest, streamRequest} {
		logs.Reset()
		w := call(s, "POST", chatPath, body, map[string]string{"X-Request-ID": "req-7"})
		var log map[string]any
		if err := json.Unmarshal(logs.Bytes(), &log); err != nil {
			t.Fatal(err)
		}
		if w.Code != 200 || log["model"] != "mock-gpt" || log["upstream"] != "local-mock" || log["request_id"] != "req-7" || log["error"] != "" || log["prompt_tokens"] != float64(3) {
			t.Fatal(w, log)
		}
		if body == streamRequest {
			first := log["ttft_ms"].(float64)
			if !w.Flushed || first < 12 || log["total_ms"].(float64)-first < 15 || !strings.HasSuffix(w.Body.String(), "data: [DONE]\n\n") ||
				log["completion_tokens"] != float64(2) || log["total_tokens"] != float64(5) {
				t.Fatal(w, log)
			}
		} else if log["total_tokens"] != float64(4) || w.Flushed {
			t.Fatal(log)
		}
		w = call(s, "POST", chatPath, body, map[string]string{"X-Mock-Status": "429"})
		if w.Code != 429 || !strings.Contains(w.Body.String(), `"retryable":true`) {
			t.Fatal(w)
		}
	}
}

func TestStreamFailures(t *testing.T) {
	for _, tc := range []struct {
		payload string
		status  int
	}{
		{"data: [DONE]\n\n", 502},
		{"data: bogus\n\n", 502},
		{"data: {\"choices\":[]}\n\n", 200},
	} {
		s := gateway(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { _, _ = io.WriteString(w, tc.payload) }), slog.New(slog.DiscardHandler))
		w := call(s, "POST", chatPath, streamRequest, nil)
		if w.Code != tc.status || !strings.Contains(w.Body.String(), `"error"`) || strings.Contains(w.Body.String(), "[DONE]") {
			t.Fatal(w)
		}
	}
}

func TestShutdownTimeout(t *testing.T) {
	s := gateway(t, mockllm.New(mockllm.Config{ChunkDelay: time.Minute}), slog.New(slog.DiscardHandler))
	s.drainTimeout = 30 * time.Millisecond
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	s.http.Addr = ln.Addr().String()
	if err := s.Start(); err == nil {
		t.Fatal("duplicate listener succeeded")
	}
	done := make(chan error, 1)
	go func() { done <- s.Serve(ln) }()
	client := &http.Client{Timeout: 3 * time.Second}
	resp, err := client.Post("http://"+ln.Addr().String()+chatPath, "application/json", strings.NewReader(streamRequest))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if err := s.Shutdown(t.Context()); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal(err)
	}
	if _, err := io.Copy(io.Discard, resp.Body); err == nil {
		t.Fatal("expected forced connection close")
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

type brokenWriter struct{ *httptest.ResponseRecorder }

func (w brokenWriter) Write([]byte) (int, error) { return 0, io.ErrClosedPipe }

func TestWriteFailures(t *testing.T) {
	w := brokenWriter{httptest.NewRecorder()}
	if err := writeEvent(w, make(chan int)); err == nil {
		t.Fatal("encoding should fail")
	}
	if err := writeEvent(w, nil); !errors.Is(err, io.ErrClosedPipe) {
		t.Fatal(err)
	}
}
