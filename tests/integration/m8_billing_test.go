package integration

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	pb "github.com/fluxgate/fluxgate/api/proto/control/v1"
	"github.com/fluxgate/fluxgate/internal/billingprobe"
	"github.com/fluxgate/fluxgate/internal/config"
	"github.com/fluxgate/fluxgate/internal/ledger"
	"github.com/fluxgate/fluxgate/internal/proxy"
	"github.com/fluxgate/fluxgate/internal/upstream"
	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/protobuf/proto"
)

func m8Events() []*ledger.UsageEvent {
	var events []*ledger.UsageEvent
	for i, name := range []string{"deep", "ali", "deep", "deep", "ali"} {
		events = append(events, &ledger.UsageEvent{
			RequestId: fmt.Sprint(i), TenantId: "test", KeyId: "test", Model: []string{"chat", "other"}[i%2], Upstream: name,
			StatusCode: []int32{200, 302, 503, 200, 401}[i], PromptTokens: 3, CompletionTokens: 4, TotalTokens: 7,
			CostMicros: []int64{3, 5, 0, 9, 0}[i], TtftMs: int64(10 + i), TotalMs: 30, CreatedAtUnixMs: int64(1 + i*1800000),
		})
	}
	return events
}

func checkM8Usage(t *testing.T, rows []*pb.UpstreamUsage) {
	t.Helper()
	deep := &pb.UpstreamUsage{Upstream: "deep", Requests: 3, ErrorRequests: 1, PromptTokens: 9, CompletionTokens: 12, TotalTokens: 21, CostMicros: 12, AvgTtftMs: 35.0 / 3}
	ali := &pb.UpstreamUsage{Upstream: "ali", Requests: 2, ErrorRequests: 1, PromptTokens: 6, CompletionTokens: 8, TotalTokens: 14, CostMicros: 5, AvgTtftMs: 12.5}
	if len(rows) != 2 || !proto.Equal(rows[0], deep) || !proto.Equal(rows[1], ali) {
		t.Fatal("unexpected upstream stats", rows)
	}
}

func TestM8BalanceMonitorAndMetrics(t *testing.T) {
	m3Leaks(t)
	db := ledger.NewMemStore()
	mustM3(t, db.SeedTenant("test", 0))
	p := newPlane(t, db, "")
	_, err := p.client.IngestUsageBatch(t.Context(), m8Events())
	mustM3(t, err)
	id, secret, key := rand.Text(), rand.Text(), rand.Text()
	t.Setenv("M8_ID", id)
	t.Setenv("M8_SECRET", secret)
	var low, denied atomic.Bool
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		switch r.URL.Path {
		case "/user/balance":
			if r.Header.Get("Authorization") != "Bearer "+key {
				t.Error("DeepSeek authorization")
			}
			value := "15.50"
			if low.Load() {
				value = "4.99"
			}
			fmt.Fprintf(w, `{"is_available":true,"balance_infos":[{"currency":"CNY","total_balance":%q}]}`, value)
		case "/bss":
			if !strings.HasPrefix(r.Header.Get("Authorization"), "ACS3-HMAC-SHA256 Credential="+id+",") || r.Header.Get("x-acs-action") != "QueryAccountBalance" {
				t.Error("BSS authorization")
			}
			if denied.Load() {
				w.WriteHeader(403)
				fmt.Fprintf(w, `{"Code":"Forbidden","Message":%q}`, id+secret)
				return
			}
			io.WriteString(w, `{"Success":true,"Data":{"AvailableAmount":"1,234.56","Currency":"CNY","AvailableCashAmount":"1,200","CreditAmount":"34.56"}}`)
		default:
			t.Error("unexpected endpoint")
		}
	}))
	t.Cleanup(srv.Close)
	cfg, err := config.Load("../../configs/gateway.example.yaml")
	mustM3(t, err)
	cfg.Admin = config.AdminConfig{Enabled: true, Token: rand.Text()}
	cfg.Control.SyncInterval = 0
	cfg.UpstreamBilling.PollInterval = 0
	deep := cfg.Upstreams[0]
	deep.Name, deep.BaseURL, deep.APIKey, deep.BillingProvider, deep.LowBalanceThreshold = "deep", srv.URL+"/v1", key, "deepseek", 5
	cfg.Upstreams = []config.UpstreamConfig{deep}
	gw, err := proxy.NewServerWithOptions(cfg, slog.New(slog.DiscardHandler), proxy.Options{Store: p.client})
	mustM3(t, err)
	t.Cleanup(func() { mustM3(t, gw.Shutdown(context.Background())) })
	request := func(method, path, body string, want int) string {
		t.Helper()
		req := httptest.NewRequest(method, path, strings.NewReader(body))
		if want != 401 && path != "/metrics" {
			req.Header.Set("Authorization", "Bearer "+cfg.Admin.Token)
		}
		w := httptest.NewRecorder()
		gw.ServeHTTP(w, req)
		raw := w.Body.String()
		if w.Code != want {
			t.Fatalf("%s %s status %d, want %d", method, path, w.Code, want)
		}
		for _, v := range []string{key, id, secret, cfg.Admin.Token, "M8_ID", "M8_SECRET", "billing_access_key_id", "billing_access_key_secret"} {
			if strings.Contains(raw, v) {
				t.Fatalf("credential exposure at %s", path)
			}
		}
		if path != "/metrics" && (w.Header().Get("Cache-Control") != "no-store" || w.Header().Get("X-Frame-Options") != "DENY") {
			t.Fatal("admin security headers")
		}
		return raw
	}
	const list = "/admin/v1/upstreams"
	const balances = list + "/balances"
	const refresh = balances + "/refresh"
	const usage = "/admin/v1/usage/stats"
	request("GET", balances, "", 401)
	request("POST", refresh, "", 401)
	request("GET", balances, "", 200)
	request("GET", list, "", 200)
	request("GET", "/metrics", "", 200)
	if hits.Load() != 0 {
		t.Fatal("GET or disabled polling issued a probe")
	}
	put := func(fields string, want int) string {
		t.Helper()
		body := fmt.Sprintf(`{"base_url":%q,"models":["chat"],"timeout_ms":3000,"billing_provider":"aliyun_bss","billing_endpoint":%q,%s}`, srv.URL, srv.URL+"/bss", fields)
		return request("PUT", list+"/ali", body, want)
	}
	for _, fields := range []string{
		`"topup_url":"javascript:alert(1)"`, `"topup_url":"data:text/html,unsafe"`,
		`"billing_access_key_id":"missing"`,
		`"billing_access_key_secret":"test","billing_access_key_id":"bad value"`,
		`"billing_access_key_id_ref":"${M8_NOT_SET}","billing_access_key_secret_ref":"${M8_SECRET}"`,
		`"billing_access_key_id_ref":"${M8_INVALID!}","billing_access_key_secret_ref":"${M8_SECRET}"`,
		`"billing_access_key_id_ref":"${M8_ID}","billing_access_key_id":"id","billing_access_key_secret":"test"`,
	} {
		put(`"weight":1,`+fields, 400)
	}
	put(`"weight":1,"billing_access_key_id_ref":"${M8_ID}","billing_access_key_secret_ref":"${M8_SECRET}"`, 200)
	type response struct {
		Balances []billingprobe.Snapshot `json:"balances"`
		Usage    []*pb.UpstreamUsage     `json:"by_upstream"`
	}
	fetch := func(force bool) response {
		t.Helper()
		method, path := "GET", balances
		if force {
			method, path = "POST", refresh
		}
		var out response
		mustM3(t, json.Unmarshal([]byte(request(method, path, "", 200)), &out))
		return out
	}
	deadline := time.Now().Add(4 * time.Second)
	for {
		out := fetch(false)
		if len(out.Balances) == 2 && out.Balances[0].Status == billingprobe.StatusOK && out.Balances[1].Status == billingprobe.StatusOK {
			checkM8Usage(t, out.Usage)
			if out.Balances[0].Balance != 1234.56 || out.Balances[1].Balance != 15.5 {
				t.Fatal("wrong balances")
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("no refresh after PUT")
		}
		time.Sleep(time.Millisecond)
	}
	current := put(`"weight":7,"keep_existing_billing_credentials":true`, 200)
	for _, part := range []string{`"has_billing_credentials":true`, `"balance":1234.56`, "https://platform.deepseek.com/top_up", "https://account.aliyun.com/billing/recharge.htm"} {
		if !strings.Contains(current, part) {
			t.Fatal("missing upstream metadata", part)
		}
	}
	records, err := p.client.ListUpstreams(t.Context(), &pb.ListUpstreamsRequest{})
	mustM3(t, err)
	ali := records.Upstreams[0]
	if ali.Weight != 7 || ali.BillingAccessKeyIdRef != "${M8_ID}" || ali.BillingAccessKeySecretRef != "${M8_SECRET}" {
		t.Fatal("lost credential references")
	}
	var stats pb.GetUsageStatsResponse
	mustM3(t, json.Unmarshal([]byte(request("GET", usage, "", 200)), &stats))
	checkM8Usage(t, stats.ByUpstream)
	var filtered pb.GetUsageStatsResponse
	mustM3(t, json.Unmarshal([]byte(request("GET", usage+"?upstream=ali", "", 200)), &filtered))
	if len(filtered.ByUpstream) != 1 || !proto.Equal(filtered.ByUpstream[0], stats.ByUpstream[1]) || filtered.Summary.TotalTokens != 14 {
		t.Fatal("upstream filter")
	}
	const deepLabels = `{provider="deepseek",upstream="deep"}`
	const aliLabels = `{provider="aliyun_bss",upstream="ali"}`
	metrics := func(parts ...string) string {
		t.Helper()
		data := request("GET", "/metrics", "", 200)
		for _, part := range parts {
			if !strings.Contains(data, "fluxgate_upstream_"+part) {
				t.Fatal("missing metric", part)
			}
		}
		return data
	}
	metrics(`balance{currency="CNY",provider="deepseek",upstream="deep"} 15.5`, `balance{currency="CNY",provider="aliyun_bss",upstream="ali"} 1234.56`,
		"low_balance"+deepLabels+" 0", "balance_available"+aliLabels+" 1", "balance_scrape_success"+deepLabels+" 1", "balance_last_check_timestamp_seconds"+deepLabels)
	if hits.Load() != 2 {
		t.Fatal("cache or scrape issued extra calls", hits.Load())
	}
	low.Store(true)
	denied.Store(true)
	out := fetch(true)
	checkM8Usage(t, out.Usage)
	if !out.Balances[1].LowBalance || out.Balances[0].Error != "permission_denied" || hits.Load() != 4 {
		t.Fatal("force refresh")
	}
	data := metrics("low_balance"+deepLabels+" 1", "balance_scrape_success"+aliLabels+" 0", "balance_available"+aliLabels+" 0")
	if strings.Contains(data, "low_balance"+aliLabels) || strings.Contains(data, `balance{currency="CNY",provider="aliyun_bss"`) {
		t.Fatal("failed probe exported stale data")
	}
	request("DELETE", list+"/ali", "", 200)
	if strings.Contains(metrics(), `upstream="ali"`) || len(fetch(false).Balances) != 1 || hits.Load() != 4 {
		t.Fatal("stale upstream")
	}
}

func TestM8DockerUpstreamBilling(t *testing.T) {
	m3Leaks(t)
	ctx := t.Context()
	pool := m6PG(t) // PostgreSQL 16, isolated search_path, two full migration passes.
	pg := ledger.NewPGStore(pool)
	u := &pb.UpstreamRecord{Name: "ali", ProviderType: "openai", Enabled: true, Weight: 1, Models: []string{"chat"}, TimeoutMs: 3000,
		BaseUrl: "https://dashscope.aliyuncs.com/v1", BillingProvider: "aliyun_bss", BillingEndpoint: "https://business.ap-southeast-1.aliyuncs.com",
		BillingAccessKeyIdRef: "${M8_ID}", BillingAccessKeySecretRef: "${M8_SECRET}", LowBalanceThreshold: 15.75, TopupUrl: "https://example.org/recharge"}
	_, err := pg.UpsertUpstream(ctx, &pb.UpsertUpstreamRequest{Upstream: u})
	mustM3(t, err)
	edit := proto.CloneOf(u)
	edit.Weight = 9
	edit.BillingAccessKeyIdRef, edit.BillingAccessKeySecretRef = "", ""
	_, err = pg.UpsertUpstream(ctx, &pb.UpsertUpstreamRequest{Upstream: edit, KeepExistingBillingCredentials: true})
	mustM3(t, err)
	// Discard the original pool. A fresh store must read references and all
	// billing metadata from the same schema with no process-local state.
	settings := pool.Config()
	pool.Close()
	reopened, err := pgxpool.NewWithConfig(ctx, settings)
	mustM3(t, err)
	t.Cleanup(reopened.Close)
	pg = ledger.NewPGStore(reopened)
	records, err := pg.ListUpstreams(ctx, &pb.ListUpstreamsRequest{})
	mustM3(t, err)
	u.Weight = 9
	if records.Version != 3 || len(records.Upstreams) != 1 || !proto.Equal(records.Upstreams[0], u) {
		t.Fatal("billing fields not restored")
	}
	t.Setenv("M8_ID", rand.Text())
	t.Setenv("M8_SECRET", rand.Text())
	resolved, err := config.ResolveUpstreams([]config.UpstreamConfig{upstream.FromRecord(records.Upstreams[0])})
	mustM3(t, err)
	if resolved[0].BillingAccessKeyID == u.BillingAccessKeyIdRef || resolved[0].BillingAccessKeySecret == u.BillingAccessKeySecretRef {
		t.Fatal("failed to resolve restored references")
	}
	var index bool
	mustM3(t, reopened.QueryRow(ctx, `SELECT to_regclass('usage_events_by_upstream_time') IS NOT NULL`).Scan(&index))
	if !index {
		t.Fatal("missing upstream index")
	}
	_, err = pg.CreateAPIKey(ctx, &pb.CreateAPIKeyRequest{TenantId: "test"})
	mustM3(t, err)
	mem := ledger.NewMemStore()
	mustM3(t, mem.SeedTenant("test", 0))
	for _, store := range []ledger.AdminStore{mem, pg} {
		_, err = store.IngestUsageBatch(ctx, m8Events())
		mustM3(t, err)
	}
	for _, q := range []*pb.GetUsageStatsRequest{{}, {Upstream: "ali"}, {Upstream: "deep", Model: "chat", TenantId: "test", FromUnixMs: 3, ToUnixMs: 7200000}, {Upstream: "absent"}} {
		want, err := mem.GetUsageStats(ctx, q)
		mustM3(t, err)
		got, err := pg.GetUsageStats(ctx, q)
		mustM3(t, err)
		if !proto.Equal(got, want) {
			t.Fatal("SQL and memory aggregation differ", got, want)
		}
		if q.Upstream == "" {
			checkM8Usage(t, got.ByUpstream)
		}
	}
}
