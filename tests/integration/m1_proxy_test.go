package integration

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/fluxgate/fluxgate/internal/config"
	"github.com/fluxgate/fluxgate/internal/mockllm"
	"github.com/fluxgate/fluxgate/internal/proxy"
	"go.uber.org/goleak"
)

const streamBody = `{"model":"mock-gpt","messages":[{"role":"user","content":"hello"}],"stream":true,"stream_options":{"include_usage":true}}`

type fixture struct {
	gateway *proxy.Server
	url     string
	client  *http.Client
}

func setup(t *testing.T, up http.Handler) *fixture {
	t.Helper()
	// Register this first: no test servers, transports or cleanup goroutines
	// should remain by the time the final cleanup runs. No custom ignore list.
	t.Cleanup(func() {
		goleak.VerifyNone(t)
		if !t.Failed() {
			t.Log("goleak: no unexpected goroutines")
		}
	})
	if up == nil {
		up = mockllm.New(mockllm.DefaultConfig())
	}
	mock := httptest.NewServer(up)
	t.Cleanup(mock.Close)
	t.Setenv("FLUXGATE_LISTEN_ADDR", "127.0.0.1:8080")
	t.Setenv("FLUXGATE_LOG_LEVEL", "info")
	c, err := config.Load("../../configs/gateway.example.yaml")
	if err != nil {
		t.Fatal(err)
	}
	c.Upstreams = c.Upstreams[:1] // M1 fixtures isolate the single upstream under test.
	c.Upstreams[0].BaseURL = mock.URL + "/v1"
	server, err := proxy.NewServer(c, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- server.Serve(ln) }()
	f := &fixture{gateway: server, url: "http://" + ln.Addr().String(), client: &http.Client{Transport: &http.Transport{}, Timeout: 60 * time.Second}}
	t.Cleanup(func() {
		f.client.CloseIdleConnections()
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := server.Shutdown(ctx); err != nil {
			t.Error(err)
		}
		if err := <-done; err != nil {
			t.Error(err)
		}
	})
	return f
}

func (f *fixture) post(ctx context.Context, body string, headers map[string]string) (*http.Response, error) {
	r, err := http.NewRequestWithContext(ctx, "POST", f.url+"/v1/chat/completions", strings.NewReader(body))
	if err != nil {
		return nil, err
	}
	r.Header.Set("Content-Type", "application/json")
	for k, v := range headers {
		r.Header.Set(k, v)
	}
	return f.client.Do(r)
}

func (f *fixture) chat(t *testing.T, body string, h map[string]string) *http.Response {
	t.Helper()
	resp, err := f.post(t.Context(), body, h)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = resp.Body.Close() })
	return resp
}

func TestNonStreamingUsage(t *testing.T) {
	f := setup(t, nil)
	resp := f.chat(t, `{"model":"mock-gpt","messages":[{"role":"user","content":"hi"}]}`, map[string]string{"X-Request-ID": "test-123"})
	var got struct {
		Object  string `json:"object"`
		Choices []struct{ Message struct{ Content string } }
		Usage   map[string]int `json:"usage"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&got); err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != 200 || resp.Header.Get("X-Request-ID") != "test-123" || got.Object != "chat.completion" ||
		len(got.Choices) != 1 || got.Choices[0].Message.Content != "hello" || got.Usage["prompt_tokens"] != 3 ||
		got.Usage["completion_tokens"] != 1 || got.Usage["total_tokens"] != 4 {
		t.Fatal(resp.StatusCode, got)
	}
}

func TestEarlyFlush(t *testing.T) {
	f := setup(t, nil)
	start := time.Now()
	resp := f.chat(t, streamBody, map[string]string{"X-Mock-Chunk-Count": "5", "X-Mock-Chunk-Delay-Ms": "80"})
	for k, v := range map[string]string{"Content-Type": "text/event-stream", "Cache-Control": "no-cache", "X-Accel-Buffering": "no", "Connection": "keep-alive"} {
		if resp.Header.Get(k) != v {
			t.Fatalf("%s=%s", k, resp.Header.Get(k))
		}
	}
	reader := bufio.NewReader(resp.Body)
	line, err := reader.ReadString('\n')
	first := time.Since(start)
	if err != nil || !strings.HasPrefix(line, "data: ") || !strings.Contains(line, `"delta"`) {
		t.Fatalf("%q: %v", line, err)
	}
	rest, err := io.ReadAll(reader)
	total := time.Since(start)
	if err != nil || !bytes.HasSuffix(rest, []byte("data: [DONE]\n\n")) || bytes.Count(rest, []byte(`"delta"`)) != 4 ||
		!bytes.Contains(rest, []byte(`"total_tokens":8`)) || total-first < 220*time.Millisecond {
		t.Fatalf("first=%v total=%v err=%v body=%s", first, total, err, rest)
	}
	t.Logf("first=%v complete=%v", first, total)
}

func TestRetryableStatuses(t *testing.T) {
	f := setup(t, nil)
	for _, code := range []int{400, 401, 403, 404, 429, 500, 503} {
		resp := f.chat(t, streamBody, map[string]string{"X-Mock-Status": strconv.Itoa(code)})
		var body struct {
			Error struct {
				Type, Message, Code string
				Retryable           *bool
			}
		}
		if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
			t.Fatal(err)
		}
		e := body.Error
		if resp.StatusCode != code || e.Code != "mock_"+strconv.Itoa(code) || e.Type == "" || e.Message == "" ||
			e.Retryable == nil || *e.Retryable != (code == 429 || code >= 500) {
			t.Fatal(code, resp.StatusCode, e)
		}
	}
}

func TestUpstreamTCPDrop(t *testing.T) {
	f := setup(t, nil)
	resp := f.chat(t, streamBody, map[string]string{"X-Mock-Drop-After-Chunks": "2", "X-Mock-Chunk-Delay-Ms": "5"})
	data, err := io.ReadAll(resp.Body)
	if err != nil || resp.StatusCode != 200 || bytes.Count(data, []byte(`"delta"`)) != 2 ||
		!bytes.Contains(data, []byte(`"error":{"type":"server_error","code":"upstream_error"`)) || bytes.Contains(data, []byte("[DONE]")) {
		t.Fatalf("body %s, err %v", data, err)
	}
	if status := f.getStatus(t, "/healthz"); status != 200 {
		t.Fatal(status)
	}
}

func (f *fixture) getStatus(t *testing.T, path string) int {
	t.Helper()
	resp, err := f.client.Get(f.url + path)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	return resp.StatusCode
}

func TestGracefulShutdown(t *testing.T) {
	f := setup(t, nil)
	if s := f.getStatus(t, "/readyz"); s != 200 {
		t.Fatal(s)
	}
	resp := f.chat(t, streamBody, map[string]string{"X-Mock-Chunk-Count": "5", "X-Mock-Chunk-Delay-Ms": "80"})
	reader := bufio.NewReader(resp.Body)
	if line, err := reader.ReadString('\n'); err != nil || !strings.Contains(line, `"delta"`) {
		t.Fatal(line, err)
	}
	done := make(chan error, 1)
	start := time.Now()
	go func() { done <- f.gateway.Shutdown(t.Context()) }()
	for f.getStatus(t, "/readyz") != 503 {
		if time.Since(start) > 150*time.Millisecond {
			t.Fatal("readiness did not change while streaming")
		}
		time.Sleep(time.Millisecond)
	}
	if elapsed := time.Since(start); elapsed > 150*time.Millisecond {
		t.Fatalf("readiness changed after %v", elapsed)
	} else {
		t.Logf("readyz returned 503 after %v", elapsed)
	}
	if s := f.getStatus(t, "/healthz"); s != 200 {
		t.Fatal(s)
	}
	if s := f.chat(t, streamBody, nil).StatusCode; s != 503 {
		t.Fatalf("new chat admitted: %d", s)
	}
	rest, err := io.ReadAll(reader)
	if err != nil || bytes.Count(rest, []byte(`"delta"`)) != 4 || !bytes.Contains(rest, []byte(`"total_tokens":8`)) ||
		!bytes.HasSuffix(rest, []byte("data: [DONE]\n\n")) {
		t.Fatalf("stream truncated: %s %v", rest, err)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

func TestConcurrentDisconnect1000(t *testing.T) {
	const n = 1000
	var active, canceled atomic.Int32
	mock := mockllm.New(mockllm.Config{ChunkCount: 10, ChunkDelay: 30 * time.Second})
	f := setup(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		active.Add(1)
		defer active.Add(-1)
		mock.ServeHTTP(w, r)
		if r.Context().Err() != nil {
			canceled.Add(1)
		}
	}))
	// The barrier is downstream of the first flushed event. Every stream must
	// be live simultaneously before even the earliest cancellation can fire.
	ready := make(chan error, n)
	release := make(chan struct{})
	// Bound only connection establishment to avoid overflowing the Windows
	// TCP accept queue. A slot is returned while the SSE request is still live.
	connecting := make(chan struct{}, 32)
	var wg sync.WaitGroup
	for i := range n {
		wg.Go(func() {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			connecting <- struct{}{}
			resp, err := f.post(ctx, streamBody, nil)
			<-connecting
			if err != nil {
				ready <- fmt.Errorf("stream %d: %w", i, err)
				return
			}
			defer resp.Body.Close()
			reader := bufio.NewReader(resp.Body)
			line, err := reader.ReadString('\n')
			if err != nil || resp.StatusCode != 200 || !strings.Contains(line, `"delta"`) {
				ready <- fmt.Errorf("stream %d: HTTP %d, first line %q (%v)", i, resp.StatusCode, line, err)
				return
			}
			ready <- nil
			<-release
			time.Sleep(time.Duration(rand.IntN(100)+1) * time.Millisecond)
			cancel()
			if _, err := io.Copy(io.Discard, reader); !errors.Is(err, context.Canceled) {
				t.Errorf("stream %d: expected cancellation, got %v", i, err)
			}
		})
	}
	var firstErr error
	for range n {
		if err := <-ready; err != nil && firstErr == nil {
			firstErr = err
		}
	}
	peak := active.Load()
	close(release)
	wg.Wait()
	if firstErr != nil || peak != n {
		t.Fatalf("concurrent streams=%d, first error=%v", peak, firstErr)
	}
	deadline := time.Now().Add(10 * time.Second)
	for active.Load() != 0 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if active.Load() != 0 || canceled.Load() != n {
		t.Fatalf("active=%d canceled=%d", active.Load(), canceled.Load())
	}
	t.Logf("simultaneous=%d upstream cancellations=%d active=%d", peak, canceled.Load(), active.Load())
}
