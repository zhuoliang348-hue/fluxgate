package observability

import (
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/fluxgate/fluxgate/internal/billingprobe"
)

func TestM8DynamicBalances(t *testing.T) {
	r := NewRegistry(nil, nil, nil)
	scrape := func() string {
		t.Helper()
		w := httptest.NewRecorder()
		r.Handler().ServeHTTP(w, httptest.NewRequest("GET", "/metrics", nil))
		if w.Code != 200 {
			t.Fatal(w.Code)
		}
		return w.Body.String()
	}
	r.SetBalanceSource(func() []billingprobe.Snapshot {
		return []billingprobe.Snapshot{
			{Upstream: "local", Provider: "none", Status: billingprobe.StatusUnsupported},
			{Upstream: "missing", Provider: "aliyun_bss", Status: billingprobe.StatusUnconfigured},
			{Upstream: "empty", Provider: "deepseek", Status: billingprobe.StatusOK, LowBalance: true, CheckedAtUnixMS: 12345},
			{Upstream: "healthy", Provider: "deepseek", Status: billingprobe.StatusOK, Available: true, Balance: 12.5, Currency: "USD"},
			{Upstream: "failed", Provider: "aliyun_bss", Status: billingprobe.StatusError},
		}
	})
	got := scrape()
	for _, part := range []string{
		`balance_last_check_timestamp_seconds{provider="deepseek",upstream="empty"} 12.345`,
		`low_balance{provider="deepseek",upstream="empty"} 1`,
		`balance_available{provider="deepseek",upstream="empty"} 0`,
		`balance{currency="USD",provider="deepseek",upstream="healthy"} 12.5`,
		`balance_scrape_success{provider="aliyun_bss",upstream="failed"} 0`,
	} {
		if !strings.Contains(got, "fluxgate_upstream_"+part) {
			t.Fatal(part)
		}
	}
	for _, part := range []string{`upstream="local"`, `upstream="missing"`, `currency=""`, `low_balance{provider="aliyun_bss"`} {
		if strings.Contains(got, part) {
			t.Fatal("unexpected metric", part)
		}
	}
	r.SetBalanceSource(nil)
	if strings.Contains(scrape(), "fluxgate_upstream_") {
		t.Fatal("source was not cleared")
	}
}
