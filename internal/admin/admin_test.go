package admin_test

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	pb "github.com/fluxgate/fluxgate/api/proto/control/v1"
	"github.com/fluxgate/fluxgate/internal/config"
	"github.com/fluxgate/fluxgate/internal/ledger"
	"github.com/fluxgate/fluxgate/internal/mockllm"
	"github.com/fluxgate/fluxgate/internal/proxy"
	"go.uber.org/goleak"
)

type suite struct {
	*testing.T
	server                   *proxy.Server
	db                       *ledger.MemStore
	token, secret, url, addr string
}

func setup(t *testing.T, separate bool) *suite {
	t.Helper()
	t.Cleanup(func() { goleak.VerifyNone(t) })
	mock := httptest.NewServer(mockllm.New(mockllm.Config{ChunkCount: 1}))
	t.Cleanup(mock.Close)
	f := &suite{T: t, token: rand.Text(), secret: rand.Text(), db: ledger.NewMemStore(), url: mock.URL + "/v1"}
	cfg, err := config.Load("../../configs/gateway.example.yaml")
	if err != nil {
		t.Fatal(err)
	}
	cfg.Admin.Enabled = true
	cfg.Admin.Token = "short"
	if cfg.Validate() == nil {
		t.Fatal("accepted short token")
	}
	cfg.Admin.Token = f.token
	if separate {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		f.addr = ln.Addr().String()
		ln.Close()
		cfg.Admin.ListenAddr = f.addr
	}
	cfg.Auth.Enabled = true
	cfg.Auth.CacheTTL = time.Hour
	cfg.Control.SyncInterval = 0
	cfg.Ledger.FlushInterval = time.Millisecond
	cfg.Upstreams = cfg.Upstreams[:1]
	u := &cfg.Upstreams[0]
	u.BaseURL = f.url
	u.Name = "main"
	u.APIKey = f.secret
	u.Models = []string{"m", "n"}
	u.ExtraHeaders = map[string]string{"X-Secret": f.secret}
	f.server, err = proxy.NewServerWithOptions(cfg, slog.New(slog.DiscardHandler), proxy.Options{Store: f.db})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := f.server.Shutdown(context.Background()); err != nil {
			t.Error(err)
		}
	})
	return f
}

func (f *suite) request(method, path, body, key string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	if key != "" {
		req.Header.Set("Authorization", "Bearer "+key)
	}
	w := httptest.NewRecorder()
	f.server.ServeHTTP(w, req)
	return w
}

func (f *suite) api(method, path, body string, code int) []byte {
	f.Helper()
	w := f.request(method, "/admin/v1/"+path, body, f.token)
	if w.Code != code || strings.Contains(w.Body.String(), f.secret) || strings.Contains(w.Body.String(), f.token) || !json.Valid(w.Body.Bytes()) {
		f.Errorf("%s %s returned %d, expected %d or unsafe response", method, path, w.Code, code)
	}
	return w.Body.Bytes()
}

func (f *suite) create(tenant string) *pb.CreateAPIKeyResponse {
	f.Helper()
	var k pb.CreateAPIKeyResponse
	body := f.api("POST", "keys", fmt.Sprintf(`{"tenant_id":%q,"name":"initial","initial_balance_micros":100000}`, tenant), 201)
	if err := json.Unmarshal(body, &k); err != nil || k.KeyInfo == nil || len(k.PlaintextKey) != 51 || !strings.HasPrefix(k.PlaintextKey, "fg_") {
		f.Fatal("invalid key issuance", err)
	}
	return &k
}

func (f *suite) chat(key, model string) *httptest.ResponseRecorder {
	return f.request("POST", "/v1/chat/completions", fmt.Sprintf(`{"model":%q,"messages":[{"role":"user","content":"hi"}],"temperature":0}`, model), key)
}

func TestM7KeyLifecycleAndRevocation(t *testing.T) {
	f := setup(t, false)
	key := f.create("a")
	if w := f.chat(key.PlaintextKey, "m"); w.Code != 200 {
		t.Fatal(w.Code, w.Body)
	}
	body := f.api("GET", "keys?tenant_id=a", "", 200)
	if bytes.Contains(body, []byte(key.PlaintextKey)) || !bytes.Contains(body, []byte(key.KeyInfo.KeyPrefix)) {
		t.Fatal("key list exposure")
	}
	path := "keys/" + key.KeyInfo.KeyId
	f.api("PATCH", path, `{"revoked":true}`, 200)
	if w := f.chat(key.PlaintextKey, "m"); w.Code != 403 || !strings.Contains(w.Body.String(), "api_key_revoked") {
		t.Fatal(w.Code, w.Body)
	}
	f.api("PATCH", path, `{"revoked":false,"rpm_limit":15,"tpm_limit":90000,"name":"updated","allowed_models":["n"]}`, 200)
	if f.chat(key.PlaintextKey, "m").Code != 403 || f.chat(key.PlaintextKey, "n").Code != 200 {
		t.Fatal("policy cache not refreshed")
	}
	f.api("PATCH", path, `{"allowed_models":[]}`, 200)
	if f.chat(key.PlaintextKey, "m").Code != 200 {
		t.Fatal("model restriction not cleared")
	}
	f.api("PATCH", "keys/missing", `{"revoked":true}`, 404)
	f.api("PATCH", path, `{"rpm_limit":-1}`, 400)
	f.api("POST", "keys", `{"bad":true}`, 400)
	f.api("PATCH", path, "{", 400)
}

func TestM7TopUpIdempotencyAndUsageStats(t *testing.T) {
	f := setup(t, false)
	a, b := f.create("a"), f.create("b")
	var wg sync.WaitGroup
	var applied, repeated atomic.Int32
	for range 20 {
		wg.Go(func() {
			body := f.api("POST", "tenants/a/topup", `{"topup_id":"same","amount_micros":300}`, 200)
			var r pb.TopUpTenantResponse
			if json.Unmarshal(body, &r) != nil || r.BalanceMicros != 100300 {
				t.Error("balance mismatch")
				return
			}
			if r.Applied {
				applied.Add(1)
			}
			if r.AlreadyExists {
				repeated.Add(1)
			}
		})
	}
	wg.Wait()
	if applied.Load() != 1 || repeated.Load() != 19 {
		t.Fatal(applied.Load(), repeated.Load())
	}
	f.api("POST", "tenants/a/topup", `{"topup_id":"same","amount_micros":301}`, 409)
	f.api("POST", "tenants/b/topup", `{"topup_id":"same","amount_micros":300}`, 409)
	f.api("POST", "tenants/a/topup", "", 400)
	f.api("GET", "tenants/a/topups?limit=no", "", 400)
	if body := f.api("GET", "tenants/a/topups?limit=4", "", 200); bytes.Count(body, []byte("same")) != 1 {
		t.Fatal(string(body))
	}
	f.api("GET", "tenants", "", 200)
	for _, v := range []struct {
		key, model string
		code       int
	}{{a.PlaintextKey, "m", 200}, {a.PlaintextKey, "m", 200}, {b.PlaintextKey, "n", 200}, {b.PlaintextKey, "missing", 404}} {
		if w := f.chat(v.key, v.model); w.Code != v.code {
			t.Fatal(w.Code, w.Body)
		}
	}
	// Wait for the asynchronous usage sink, then compare an independently
	// known request sequence against each aggregation dimension.
	var data pb.GetUsageStatsResponse
	for deadline := time.Now().Add(3 * time.Second); ; {
		body := f.api("GET", "usage/stats?window=24h", "", 200)
		if err := json.Unmarshal(body, &data); err != nil {
			t.Fatal(err)
		}
		if data.Summary.GetTotalRequests() == 4 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal(string(body))
		}
		time.Sleep(time.Millisecond)
	}
	s := data.Summary
	if s.SuccessRequests != 3 || s.ErrorRequests != 1 || s.CacheHits != 1 || s.PromptTokens != 9 || s.CompletionTokens != 3 || s.TotalTokens != 12 || s.TotalCostMicros != 10 {
		t.Fatal(s)
	}
	if len(data.ByModel) != 3 || data.ByModel[0].Model != "m" || data.ByModel[0].Requests != 2 || data.ByModel[0].CostMicros != 5 || data.ByModel[1].ErrorRequests != 1 || data.ByModel[2].TotalTokens != 4 {
		t.Fatal(data.ByModel)
	}
	var requests, tokens, cost int64
	for _, b := range data.ByBucket {
		requests += b.Requests
		tokens += b.TotalTokens
		cost += b.CostMicros
	}
	if requests != 4 || tokens != 12 || cost != 10 {
		t.Fatal(data.ByBucket)
	}
	if body := f.api("GET", "usage/stats?tenant_id=a&model=m&from_ms=1&to_ms=9999999999999", "", 200); !bytes.Contains(body, []byte(`"total_requests":2`)) {
		t.Fatal(string(body))
	}
	for _, q := range []string{"window=bad", "to_ms=-1", "from_ms=hi", "from_ms=2&to_ms=1"} {
		f.api("GET", "usage/stats?"+q, "", 400)
	}
}

func TestM7AdminSecurity(t *testing.T) {
	f := setup(t, false)
	assets := map[string]string{"/admin/": "text/html", "/admin/app.css": "text/css", "/admin/app.js": "text/javascript"}
	for _, path := range []string{"/admin", "/admin/", "/admin/app.css", "/admin/app.js", "/admin/v1/keys", "/admin/v1/unknown"} {
		for _, key := range []string{"", rand.Text()} {
			w := f.request("GET", path, "", key)
			if typ := assets[path]; typ != "" && w.Header().Get("Content-Type") != typ+"; charset=utf-8" {
				t.Fatal(path, w.Header().Get("Content-Type"))
			}
			for _, h := range []string{"Content-Security-Policy", "Cache-Control", "Referrer-Policy", "X-Frame-Options", "X-Content-Type-Options"} {
				if w.Header().Get(h) == "" {
					t.Fatal(path, h)
				}
			}
			if strings.Contains(path, "v1") && (w.Code != 401 || w.Header().Get("WWW-Authenticate") != "Bearer") {
				t.Fatal(w.Code)
			}
			if path == "/admin" && w.Header().Get("Location") != "/admin/" {
				t.Fatal("redirect")
			}
			if strings.Contains(w.Body.String(), f.secret) || strings.Contains(w.Body.String(), f.token) {
				t.Fatal("leaked secret")
			}
		}
	}
	f.api("GET", "upstreams", "", 200)
	put := fmt.Sprintf(`{"provider_type":"openai","base_url":%q,"models":["m"],"weight":1,"timeout_ms":1000,"api_key":%q}`, f.url, f.secret)
	f.api("PUT", "upstreams/spare", put, 200)
	f.api("PUT", "upstreams/spare", strings.Replace(put, `"weight":1`, `"weight":0`, 1), 400)
	f.api("PUT", "upstreams/spare", "{}", 400)
	f.api("PUT", "upstreams/spare", "{", 400)
	f.api("POST", "upstreams/reload", "", 200)
	f.api("DELETE", "upstreams/main", "", 200)
	f.api("DELETE", "upstreams/spare", "", 400)
	f.api("GET", "unknown", "", 404)
}

func TestM7SeparateAdmin(t *testing.T) {
	f := setup(t, true)
	if f.request("GET", "/admin/", "", f.token).Code != 404 {
		t.Fatal("exposed console")
	}
	req, _ := http.NewRequest("GET", "http://"+f.addr+"/admin/v1/upstreams", nil)
	req.Header.Set("Authorization", "Bearer "+f.token)
	client := &http.Client{Timeout: time.Second}
	defer client.CloseIdleConnections()
	resp, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(resp.Body)
	if resp.StatusCode != 200 || err != nil || bytes.Contains(data, []byte(f.secret)) {
		t.Fatal(resp.StatusCode, err)
	}
}
