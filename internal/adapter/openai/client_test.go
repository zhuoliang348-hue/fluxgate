package openai

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"

	jsonv2 "encoding/json/v2"
	"github.com/fluxgate/fluxgate/internal/adapter"
	"github.com/fluxgate/fluxgate/internal/config"
)

func client(t *testing.T, h http.HandlerFunc) *Client {
	t.Helper()
	upstream := httptest.NewServer(h)
	t.Cleanup(upstream.Close)
	c := New(config.UpstreamConfig{BaseURL: upstream.URL + "/v1/", APIKey: "test-key", Timeout: 5 * time.Second},
		config.TransportConfig{DialTimeout: time.Second, IdleConnTimeout: time.Second, ResponseHeaderTimeout: time.Second, MaxIdleConns: 20, MaxIdleConnsPerHost: 10})
	t.Cleanup(c.CloseIdleConnections)
	return c
}

func TestCompletionRoundTrip(t *testing.T) {
	payload := `{"model":"m","messages":[{"role":"user","name":"alice","content":[{"type":"text","text":"test"}]}],"stream":false,"temperature":0,"max_tokens":20,"stream_options":{"include_usage":true},"tools":[{"type":"function"}],"seed":9007199254740993}`
	var req adapter.ChatRequest
	if err := jsonv2.Unmarshal([]byte(payload), &req); err != nil {
		t.Fatal(err)
	}
	req.Headers = make(http.Header)
	req.Headers.Set("Authorization", "do not forward")
	req.Headers.Set("Cookie", "secret")
	req.Headers.Set("X-Request-ID", "abc")
	var remote string
	c := client(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/chat/completions" || r.Method != "POST" || r.Header.Get("Authorization") != "Bearer test-key" ||
			r.Header.Get("X-Request-ID") != "abc" || r.Header.Get("Cookie") != "" {
			t.Error(r.URL, r.Header)
		}
		if remote == "" {
			remote = r.RemoteAddr
		} else if remote != r.RemoteAddr {
			t.Error("connection was not reused")
		}
		var want, got any
		a := json.NewDecoder(strings.NewReader(payload))
		b := json.NewDecoder(r.Body)
		a.UseNumber()
		b.UseNumber()
		if a.Decode(&want) != nil || b.Decode(&got) != nil || !reflect.DeepEqual(got, want) {
			t.Errorf("body changed: %#v", got)
		}
		_, _ = io.WriteString(w, `{"id":"42","choices":[{"message":{"content":"ok"}}],"usage":{"total_tokens":7,"details":{"cached":3}},"system_fingerprint":"fp"}`)
	})
	tr := c.http.Transport.(*http.Transport)
	if !tr.ForceAttemptHTTP2 || tr.MaxIdleConnsPerHost != 10 || tr.ResponseHeaderTimeout != time.Second || tr.IdleConnTimeout != time.Second {
		t.Fatal("transport settings")
	}
	for range 2 {
		resp, err := c.ChatCompletion(t.Context(), &req)
		if err != nil || resp.ID != "42" || resp.Usage.TotalTokens != 7 || !strings.Contains(string(resp.Extra), "fp") || !strings.Contains(string(resp.Usage.Extra), "cached") {
			t.Fatal(resp, err)
		}
	}
}

func TestHTTPFailures(t *testing.T) {
	for _, status := range []int{400, 401, 403, 404, 429, 500, 503, 302} {
		t.Run(strconv.Itoa(status), func(t *testing.T) {
			c := client(t, func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(status)
				if status == 503 {
					_, _ = io.WriteString(w, "not json")
					return
				}
				code := `"up_error"`
				if status == 429 {
					code = "429"
				}
				_, _ = fmt.Fprintf(w, `{"error":{"type":"custom","message":"oops","code":%s}}`, code)
			})
			_, err := c.ChatCompletion(t.Context(), &adapter.ChatRequest{})
			var e *adapter.ProviderError
			want := status
			if status == 302 {
				want = 502
			}
			if !errors.As(err, &e) || e.StatusCode != want || e.Retryable != (want == 429 || want >= 500) {
				t.Fatalf("unexpected error %#v", err)
			}
			if status == 429 && (e.Code != "429" || e.Message != "oops" || e.Type != "custom") {
				t.Fatal(e)
			}
			if status == 400 && e.Code != "up_error" {
				t.Fatal(e)
			}
			if _, err := c.ChatCompletionStream(t.Context(), &adapter.ChatRequest{}); !errors.As(err, &e) || e.StatusCode != want {
				t.Fatal(err)
			}
		})
	}
}

func TestStreamLongLineAndUsage(t *testing.T) {
	long := strings.Repeat("z", 200<<10)
	c := client(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Accept") != "text/event-stream" {
			t.Error(r.Header)
		}
		_, _ = fmt.Fprintf(w, ": ping\r\n\r\nevent: message\r\ndata: {\"choices\":[{\"delta\":{\"content\":\"%s\"}}]}\r\n\r\n", long)
		_, _ = io.WriteString(w, "data:{\"choices\":[],\"usage\":{\"total_tokens\":77}}\n\ndata: [DONE]\n\n")
	})
	reader, err := c.ChatCompletionStream(t.Context(), &adapter.ChatRequest{})
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	first, err := reader.Recv(t.Context())
	if err != nil || !strings.Contains(string(first.Choices[0]), long) {
		t.Fatal(err)
	}
	last, err := reader.Recv(t.Context())
	if err != nil || last.Usage.TotalTokens != 77 {
		t.Fatal(last, err)
	}
	if _, err := reader.Recv(t.Context()); err != io.EOF {
		t.Fatal(err)
	}
	if err := reader.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestUsageOnlyAndInvalidChunk(t *testing.T) {
	c := client(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-Mock-Future") != "yes" {
			t.Error("mock extension not forwarded")
		}
		_, _ = io.WriteString(w, "data: {\"usage\":{\"total_tokens\":9}}\n\ndata: {\"id\":\"bad\"}\n\n")
	})
	s, err := c.ChatCompletionStream(t.Context(), &adapter.ChatRequest{Headers: http.Header{"X-Mock-Future": {"yes"}}})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	v, err := s.Recv(t.Context())
	if err != nil || v.Choices != nil || v.Usage.TotalTokens != 9 {
		t.Fatal(v, err)
	}
	_, err = s.Recv(t.Context())
	if e := adapter.AsProviderError(err); e.StatusCode != 502 || e.Code != "invalid_chunk" {
		t.Fatal(e)
	}
}

func TestInvalidAndTruncated(t *testing.T) {
	c := client(t, func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, r.Header.Get("X-Request-ID"))
	})
	for _, value := range []string{"bad", "null", "{}"} {
		req := &adapter.ChatRequest{Headers: make(http.Header)}
		req.Headers.Set("X-Request-ID", value)
		if _, err := c.ChatCompletion(t.Context(), req); err == nil {
			t.Fatal("invalid response accepted")
		}
	}
	for _, payload := range []string{"data: bad\n\n", "data: null\n\n", "data: {}\n", ": incomplete\n\n", "data: [DO"} {
		bad := client(t, func(w http.ResponseWriter, r *http.Request) { _, _ = io.WriteString(w, payload) })
		reader, err := bad.ChatCompletionStream(t.Context(), &adapter.ChatRequest{})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := reader.Recv(t.Context()); err == nil || errors.Is(err, io.EOF) {
			t.Fatalf("payload %q: %v", payload, err)
		}
	}
	if _, err := readLine(bufio.NewReader(strings.NewReader(strings.Repeat("x", 9<<20)))); err == nil {
		t.Fatal("oversize line")
	}
}

func TestCancellationInterruptsRead(t *testing.T) {
	for _, mode := range []string{"parent", "recv", "close", "idle"} {
		t.Run(mode, func(t *testing.T) {
			disconnected := make(chan struct{})
			c := client(t, func(w http.ResponseWriter, r *http.Request) {
				_ = http.NewResponseController(w).Flush()
				<-r.Context().Done()
				close(disconnected)
			})
			parent, cancelParent := context.WithCancel(t.Context())
			defer cancelParent()
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			reader, err := c.ChatCompletionStream(parent, &adapter.ChatRequest{})
			if err != nil {
				t.Fatal(err)
			}
			defer reader.Close()
			result := make(chan error, 1)
			if mode != "idle" {
				go func() { _, err := reader.Recv(ctx); result <- err }()
				time.Sleep(10 * time.Millisecond)
			}
			switch mode {
			case "parent", "idle":
				cancelParent()
			case "recv":
				cancel()
			case "close":
				_ = reader.Close()
			}
			select {
			case <-disconnected:
			case <-time.After(time.Second):
				t.Fatal("upstream not canceled")
			}
			if mode != "idle" {
				select {
				case err := <-result:
					if !errors.Is(err, context.Canceled) {
						t.Fatal(err)
					}
				case <-time.After(time.Second):
					t.Fatal("Recv still blocked")
				}
			}
		})
	}
}

func TestResponseHeaderTimeout(t *testing.T) {
	c := client(t, func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		select {
		case <-r.Context().Done():
		case <-time.After(2 * time.Second):
			t.Error("upstream did not observe header timeout")
		}
	})
	c.http.Transport.(*http.Transport).ResponseHeaderTimeout = 25 * time.Millisecond
	_, err := c.ChatCompletion(t.Context(), &adapter.ChatRequest{})
	var e *adapter.ProviderError
	if !errors.As(err, &e) || e.StatusCode != 504 || !e.Retryable {
		t.Fatal(err)
	}
}

func TestStreamLifetimeTimeout(t *testing.T) {
	c := client(t, func(w http.ResponseWriter, r *http.Request) {
		_ = http.NewResponseController(w).Flush()
		<-r.Context().Done()
	})
	c.timeout = 150 * time.Millisecond
	reader, err := c.ChatCompletionStream(t.Context(), &adapter.ChatRequest{})
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	_, err = reader.Recv(t.Context())
	var e *adapter.ProviderError
	if !errors.As(err, &e) || e.StatusCode != 504 || !e.Retryable {
		t.Fatalf("expected retryable provider timeout, got %#v", err)
	}
}
