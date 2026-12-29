package integration

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/fluxgate/fluxgate/internal/auth"
	"github.com/fluxgate/fluxgate/internal/config"
	"github.com/fluxgate/fluxgate/internal/ledger"
	"github.com/fluxgate/fluxgate/internal/observability"
	"github.com/fluxgate/fluxgate/internal/proxy"
)

func TestM6ProviderProtocol(t *testing.T) {
	m3Leaks(t)
	t.Setenv("DEEPSEEK_API_KEY", "primary-test")
	t.Setenv("DASHSCOPE_API_KEY", "backup-test")
	cfg, err := config.Load("../../configs/gateway.live.example.yaml")
	mustM3(t, err)
	cfg.Server.MetricsListenAddr = ""
	const thought = `"reasoning_content":"推理 Δ\n⌘"`
	const failure = `{"error":{"message":"stream unavailable","code":"busy","type":"service_error"}}`
	for n := range cfg.Upstreams {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			var body struct {
				Model    string
				Stream   bool
				Messages []struct{ Content string }
			}
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil || len(body.Messages) != 1 {
				t.Error("bad request")
				return
			}
			msg := body.Messages[0].Content
			want := []string{"deepseek-flash", "qwen-plus"}[n]
			if body.Model != want || r.Header.Get("Authorization") != "Bearer "+[]string{"primary-test", "backup-test"}[n] || r.Header.Get("X-Mock-Status") != "" {
				t.Error("wrong credential, route or mock header", n, body.Model)
			}
			if n == 0 {
				if r.Header.Get("User-Agent") != "FluxGate" {
					t.Error("missing extra header")
				}
				if msg == "failover" {
					w.WriteHeader(401)
					return
				}
			}
			if msg == "inline" {
				fmt.Fprintf(w, "data: %s\n\n", failure)
				return
			}
			if body.Stream {
				fmt.Fprintf(w, "data: {\"choices\":[{\"delta\":{%s}}]}\n\ndata: [DONE]\n\n", thought)
			} else {
				fmt.Fprintf(w, `{"choices":[{"message":{%s}}]}`, thought)
			}
		}))
		t.Cleanup(srv.Close)
		cfg.Upstreams[n].BaseURL = srv.URL
	}
	gw, err := proxy.NewServer(cfg, slog.New(slog.DiscardHandler))
	mustM3(t, err)
	defer gw.Shutdown(context.Background())
	for _, tc := range []struct{ logical, message, model, attempts string }{
		{"chat-default", "failover", "qwen-plus", "2"},
		{"deepseek-reasoner", "ordinary", "deepseek-flash", "1"},
		{"qwen-plus", "ordinary", "qwen-plus", "1"},
	} {
		for _, stream := range []bool{false, true} {
			payload := fmt.Sprintf(`{"model":%q,"messages":[{"role":"user","content":%q}],"stream":%t}`, tc.logical, tc.message, stream)
			req := httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(payload))
			req.Header.Set("X-Mock-Status", "500")
			w := httptest.NewRecorder()
			gw.ServeHTTP(w, req)
			if w.Code != 200 || w.Header().Get("X-FluxGate-Attempts") != tc.attempts || w.Header().Get("X-FluxGate-Upstream-Model") != tc.model || !strings.Contains(w.Body.String(), thought) {
				t.Fatal(tc, stream, w.Code, w.Header(), w.Body)
			}
		}
	}
	req := httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(`{"model":"qwen-plus","stream":true,"messages":[{"role":"user","content":"inline"}]}`))
	w := httptest.NewRecorder()
	gw.ServeHTTP(w, req)
	if w.Code != 502 || !strings.Contains(w.Body.String(), `"code":"busy"`) || !strings.Contains(w.Body.String(), "service_error") || !strings.Contains(w.Body.String(), "stream unavailable") {
		t.Fatal(w.Code, w.Body)
	}
	docker, err := os.ReadFile("../../Dockerfile")
	mustM3(t, err)
	if !bytes.Contains(docker, []byte("RUN apk add --no-cache ca-certificates")) || !bytes.Contains(docker, []byte("USER 10001:10001")) {
		t.Fatal("runtime image requirements")
	}
	demo, err := config.Load("../../deploy/fluxgate.yaml")
	mustM3(t, err)
	if *demo.Proxy.AllowMockHeaders {
		t.Fatal("mock headers enabled")
	}
}

func TestM6SSEDisconnect(t *testing.T) {
	m3Leaks(t)
	disconnectM6(t, ledger.NewMemStore())
}

// Use a real HTTP disconnect after exactly two flushed data frames. The
// provider cannot race ahead to a usage frame or a clean end of stream.
func disconnectM6(t *testing.T, db ledger.Provisioner) {
	t.Helper()
	ctx := t.Context()
	const initial = 1000
	mustM3(t, db.SeedKey(ctx, auth.HashKey("sse-test"), ledger.Key{TenantID: "sse", KeyID: "sse-key", BalanceMicros: initial}))
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-Mock-Status") == "503" {
			w.WriteHeader(503)
			return
		}
		for _, s := range []string{`{"reasoning_content":"推理"}`, `{"content":"OK"}`} {
			fmt.Fprintf(w, "data: {\"choices\":[{\"delta\":%s}]}\n\n", s)
			w.(http.Flusher).Flush()
		}
		select {
		case <-r.Context().Done():
		case <-time.After(5 * time.Second):
			t.Error("upstream was not canceled")
		}
	}))
	defer upstream.Close()
	cfg, err := config.Load("../../configs/gateway.example.yaml")
	mustM3(t, err)
	cfg.Auth.Enabled = true
	cfg.Upstreams = cfg.Upstreams[:1]
	cfg.Upstreams[0].BaseURL = upstream.URL
	cfg.Pricing.DefaultMaxTokens = 8
	var logs bytes.Buffer
	gw, err := proxy.NewServerWithOptions(cfg, observability.NewLogger(&logs, cfg.Logging), proxy.Options{Store: db})
	mustM3(t, err)
	defer gw.Shutdown(context.Background())
	srv := httptest.NewServer(gw)
	defer srv.Close()
	post := func(fail bool) *http.Response {
		req, err := http.NewRequestWithContext(ctx, "POST", srv.URL+"/v1/chat/completions", strings.NewReader(streamBody))
		mustM3(t, err)
		req.Header.Set("Authorization", "Bearer sse-test")
		if fail {
			req.Header.Set("X-Mock-Status", "503")
		}
		resp, err := srv.Client().Do(req)
		mustM3(t, err)
		return resp
	}
	bad := post(true)
	io.Copy(io.Discard, bad.Body)
	bad.Body.Close()
	if bad.StatusCode != 503 {
		t.Fatal(bad.StatusCode)
	}
	resp := post(false)
	defer resp.Body.Close()
	scanner := bufio.NewScanner(resp.Body)
	for _, want := range []string{"推理", "OK"} {
		for scanner.Scan() && scanner.Text() == "" {
		}
		if !strings.Contains(scanner.Text(), want) {
			t.Fatal(scanner.Text(), scanner.Err())
		}
	}
	mustM3(t, resp.Body.Close())
	srv.Close()
	mustM3(t, gw.Shutdown(ctx))
	bal, err := db.GetTenantBalance(ctx, "sse")
	mustM3(t, err)
	// Prompt = 4, completion = ceil((6+2)/4) = 2.
	if bal.BalanceMicros != initial-8 || bal.ReservedMicros != 0 || bal.TotalSettledMicros != 8 || bal.UsageEventCount != 2 || strings.Count(logs.String(), `"usage_estimated":true`) != 1 || !strings.Contains(logs.String(), `"cost_micros":8`) {
		t.Fatal(bal, logs.String())
	}
	t.Log("two frames, estimated cost 8 micros; pre-stream failure refunded, difference=0")
}
