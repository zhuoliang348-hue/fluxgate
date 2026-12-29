package proxy

import (
	"bytes"
	"context"
	"encoding/json/jsontext"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/fluxgate/fluxgate/internal/adapter"
	"github.com/fluxgate/fluxgate/internal/auth"
	"github.com/fluxgate/fluxgate/internal/batch"
	"github.com/fluxgate/fluxgate/internal/ledger"
	"github.com/fluxgate/fluxgate/internal/observability"
	"go.uber.org/goleak"
)

func TestM6MetricsAndBacklog(t *testing.T) {
	t.Cleanup(func() { goleak.VerifyNone(t) })
	cfg := testConfig(t)
	cfg.Batch.Enabled = true
	cfg.Batch.MaxActiveItemsPerTenant = 1
	cfg.Server.MetricsToken = "scrape"
	redis := miniredis.RunT(t)
	redis.RequireAuth("gateway-test")
	cfg.Redis.Addr, cfg.Redis.Password = redis.Addr(), "gateway-test"
	opts := Options{BatchStore: batch.NewMemStore()}
	log := slog.New(slog.DiscardHandler)
	gw, err := NewServerWithOptions(cfg, log, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer gw.Shutdown(context.Background())
	if gw.http.MaxHeaderBytes != 65536 {
		t.Fatal(gw.http.MaxHeaderBytes)
	}
	for token, want := range map[string]int{"": 401, "Bearer wrong": 401, "Bearer scrape": 200} {
		if got := call(gw, "GET", "/metrics", "", map[string]string{"Authorization": token}); got.Code != want {
			t.Fatal(got.Code)
		}
	}
	const body = `{"items":[` + normalRequest + `]}`
	for _, tc := range []struct {
		key  string
		code int
	}{{"a", 202}, {"a", 202}, {"b", 429}, {"", 429}} {
		res := call(gw, "POST", "/v1/batches", body, map[string]string{"Idempotency-Key": tc.key})
		if res.Code != tc.code || tc.code == 429 && (!strings.Contains(res.Body.String(), "batch_backlog_exceeded") || !strings.Contains(res.Body.String(), "rate_limit_error")) {
			t.Fatal(res.Code, res.Body)
		}
	}
	if err := gw.Shutdown(t.Context()); err != nil {
		t.Fatal(err)
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	cfg.Server.MetricsListenAddr = ln.Addr().String()
	if _, err := NewServerWithOptions(cfg, log, opts); err == nil {
		t.Fatal("accepted occupied metrics address")
	}
	ln.Close()
	isolated, err := NewServerWithOptions(cfg, log, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer isolated.Shutdown(context.Background())
	if got := call(isolated, "GET", "/metrics", "", nil); got.Code != 404 {
		t.Fatal(got.Code)
	}
	client := http.Client{Transport: &http.Transport{}, Timeout: time.Second}
	defer client.CloseIdleConnections()
	for token, want := range map[string]int{"": 401, "Bearer wrong": 401, "Bearer scrape": 200} {
		req, err := http.NewRequest("GET", "http://"+cfg.Server.MetricsListenAddr+"/metrics", nil)
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Authorization", token)
		res, err := client.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		data, err := io.ReadAll(res.Body)
		res.Body.Close()
		if err != nil || res.StatusCode != want || want == 200 && !bytes.Contains(data, []byte("fluxgate_")) {
			t.Fatal(res.StatusCode, err)
		}
	}
}

type ttlStore struct {
	ledger.Store
	ttl    time.Duration
	events []*ledger.UsageEvent
}

func (s *ttlStore) ReserveWithTTL(ctx context.Context, id, tenant, key, model string, estimate int64, ttl time.Duration) (ledger.Result, error) {
	s.ttl = ttl
	return s.Store.ReserveWithTTL(ctx, id, tenant, key, model, estimate, ttl)
}

func (s *ttlStore) IngestUsageBatch(ctx context.Context, events []*ledger.UsageEvent) (int64, error) {
	s.events = append(s.events, events...)
	return s.Store.IngestUsageBatch(ctx, events)
}

func TestM6StreamUsage(t *testing.T) {
	defer goleak.VerifyNone(t)
	const role = `{"delta":{"role":"assistant","tool_calls":[{"index":0,"id":"id","type":"function"}]}}`
	const content = `{"delta":{"reasoning_content":"思考","content":"a","tool_calls":[{"function":{"name":"go","arguments":"{}"}}]}}`
	if n := streamOutputBytes(&adapter.StreamChunk{Choices: []jsontext.Value{[]byte(role), []byte(content)}}); n != 11 {
		t.Fatal(n)
	}
	const usage = `{"choices":[],"usage":{"prompt_tokens":1,"completion_tokens":1,"total_tokens":2}}`
	const inline = `{"error":{"type":"server_error","message":"overloaded","code":"busy"}}`
	frames := make(chan string, 5)
	for _, body := range []string{
		"data: {\"choices\":[" + role + "]}\n\ndata: [DONE]\n\n",
		"data: {\"choices\":[" + content + "]}\n\ndata: " + inline + "\n\n",
		"data: {\"choices\":[" + content + "]}\n\ndata: " + usage + "\n\ndata: [DONE]\n\n",
		"data: " + inline + "\n\n",
		"data: {\"choices\":[" + content + "]}\n\ndata: [DONE]\n\n",
	} {
		frames <- body
	}
	close(frames)
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { io.WriteString(w, <-frames) }))
	defer up.Close()
	cfg := testConfig(t)
	cfg.Auth.Enabled = true
	cfg.Upstreams[0].BaseURL = up.URL
	cfg.Upstreams[0].Timeout = 6 * time.Minute
	cfg.Pricing.DefaultMaxTokens = 8
	db := ledger.NewMemStore()
	if err := db.SeedKey(t.Context(), auth.HashKey("test"), ledger.Key{TenantID: "t", KeyID: "k", BalanceMicros: 100, TPMLimit: 25}); err != nil {
		t.Fatal(err)
	}
	spy := &ttlStore{Store: db}
	var logs bytes.Buffer
	gw, err := NewServerWithOptions(cfg, observability.NewLogger(&logs, cfg.Logging), Options{Store: spy, Clock: func() time.Time { return time.Unix(1, 0) }})
	if err != nil {
		t.Fatal(err)
	}
	defer gw.Shutdown(context.Background())
	for n, want := range []int{200, 200, 200, 502, 200} {
		if n == 4 {
			gw.writeEvent = func(http.ResponseWriter, any) error { return io.ErrClosedPipe }
		}
		w := call(gw, "POST", chatPath, streamRequest, map[string]string{"Authorization": "Bearer test"})
		if w.Code != want || n == 1 && !strings.Contains(w.Body.String(), "busy") {
			t.Fatal(n, w.Code, w.Body)
		}
	}
	w := call(gw, "GET", "/metrics", "", nil)
	if !strings.Contains(w.Body.String(), "fluxgate_billing_estimated_settlements_total 1") || strings.Count(logs.String(), `"usage_estimated":true`) != 1 {
		t.Fatal(w.Body, logs.String())
	}
	if err := gw.Shutdown(t.Context()); err != nil {
		t.Fatal(err)
	}
	if len(spy.events) != 5 || spy.ttl != 6*time.Minute {
		t.Fatal(len(spy.events), spy.ttl)
	}
	for n, want := range []int64{0, 10, 3, 0, 0} {
		if spy.events[n].CostMicros != want {
			t.Fatal(n, spy.events[n])
		}
	}
	if e := spy.events[1]; e.PromptTokens != 4 || e.CompletionTokens != 3 || e.TotalTokens != 7 {
		t.Fatal(e)
	}
}
