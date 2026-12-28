package mockllm

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func chat(stream bool) *http.Request {
	body := `{"model":"mock-gpt","messages":[{"role":"user","content":"test"}]`
	if stream {
		body += `,"stream":true`
	}
	return httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(body+"}"))
}

func TestModelsChatAndOverrides(t *testing.T) {
	h := New(Config{})
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest("GET", "/v1/models", nil))
	if !strings.Contains(w.Body.String(), `"id":"mock-gpt"`) {
		t.Fatal(w.Body)
	}
	r := chat(true)
	r.Header.Set("X-Mock-Chunk-Count", "2")
	r.Header.Set("X-Mock-TTFT-Ms", "12")
	r.Header.Set("X-Mock-Chunk-Delay-Ms", "10")
	start := time.Now()
	w = httptest.NewRecorder()
	h.ServeHTTP(w, r)
	if time.Since(start) < 30*time.Millisecond || !w.Flushed || strings.Count(w.Body.String(), "data: ") != 4 ||
		!strings.Contains(w.Body.String(), `"completion_tokens":2`) || !strings.HasSuffix(w.Body.String(), "data: [DONE]\n\n") {
		t.Fatal(w.Body)
	}
	w = httptest.NewRecorder()
	h.ServeHTTP(w, chat(true))
	if strings.Count(w.Body.String(), "data: ") != 7 {
		t.Fatal("overrides affected another request")
	}
	w = httptest.NewRecorder()
	h.ServeHTTP(w, chat(false))
	if !json.Valid(w.Body.Bytes()) || !strings.Contains(w.Body.String(), `"total_tokens":4`) {
		t.Fatal(w.Body)
	}
}

func TestErrors(t *testing.T) {
	h := New(DefaultConfig())
	for key, value := range map[string]string{"X-Mock-Status": "429", "X-Mock-TTFT-Ms": "-1", "X-Mock-Chunk-Count": "bad", "X-Mock-Chunk-Delay-Ms": "600001", "X-Mock-Drop-After-Chunks": "-1"} {
		r := chat(false)
		r.Header.Set(key, value)
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		want := 400
		if key == "X-Mock-Status" {
			want = 429
		}
		if w.Code != want || !strings.Contains(w.Body.String(), `"error"`) {
			t.Fatal(key, w)
		}
	}
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader("{")))
	if w.Code != 400 {
		t.Fatal(w)
	}
	w = httptest.NewRecorder()
	New(Config{Status: 503}).ServeHTTP(w, chat(false))
	if w.Code != 503 || !strings.Contains(w.Body.String(), "server_error") {
		t.Fatal(w)
	}
}

func TestCancelWait(t *testing.T) {
	for _, ttft := range []time.Duration{0, time.Hour} {
		ctx, cancel := context.WithCancel(t.Context())
		r := chat(true).WithContext(ctx)
		done := make(chan struct{})
		go func() {
			defer close(done)
			New(Config{TTFT: ttft, ChunkDelay: time.Hour}).ServeHTTP(httptest.NewRecorder(), r)
		}()
		time.Sleep(10 * time.Millisecond)
		cancel()
		select {
		case <-done:
		case <-time.After(time.Second):
			t.Fatal("ignores cancellation")
		}
	}
}

func TestTCPDrop(t *testing.T) {
	srv := httptest.NewServer(New(Config{DropAfterChunks: 2}))
	defer srv.Close()
	resp, err := srv.Client().Post(srv.URL+"/v1/chat/completions", "application/json", chat(true).Body)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(resp.Body)
	if err == nil || bytes.Count(data, []byte("data: ")) != 2 || bytes.Contains(data, []byte("[DONE]")) {
		t.Fatalf("body=%s err=%v", data, err)
	}
}
