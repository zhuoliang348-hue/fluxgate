package billingprobe

import (
	"encoding/hex"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/fluxgate/fluxgate/internal/config"
	"go.uber.org/goleak"
)

const testNonce = "00112233445566778899aabbccddeeff"
const emptyHash = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
const testSigned = "host;x-acs-action;x-acs-content-sha256;x-acs-date;x-acs-signature-nonce;x-acs-version"

func testNow() time.Time { return time.Date(2026, 1, 2, 11, 4, 5, 0, time.FixedZone("east", 8*3600)) }

func TestM8AliyunSignature(t *testing.T) {
	req, _ := http.NewRequest("POST", "https://business.aliyuncs.com", nil)
	got, err := signAliyun(req, "test-id", "test-secret", testNow(), testNonce)
	// Fixed vector calculated independently from the canonical request below.
	want := "POST\n/\n\nhost:business.aliyuncs.com\nx-acs-action:QueryAccountBalance\nx-acs-content-sha256:" + emptyHash +
		"\nx-acs-date:2026-01-02T03:04:05Z\nx-acs-signature-nonce:" + testNonce + "\nx-acs-version:2017-12-14\n\n" + testSigned + "\n" + emptyHash
	auth := "ACS3-HMAC-SHA256 Credential=test-id,SignedHeaders=" + testSigned + ",Signature=a3ee273576b2905b3e7c31dc51aa192dec3a05ee729646ae36ad3447472ffa1a"
	if err != nil || got != want || signedHeaders != testSigned || req.Header.Get("x-acs-content-sha256") != emptyHash || req.Header.Get("Authorization") != auth {
		t.Fatal("incorrect ACS3 signature vector", err)
	}
	local, _ := http.NewRequest("POST", "http://localhost:1234/custom%20path?z=a+b&a=~&z=%2B", nil)
	got, err = signAliyun(local, "test-id", "test-secret", testNow(), testNonce)
	if err != nil || !strings.HasPrefix(got, "POST\n/custom%20path\na=~&z=%2B&z=a%20b\nhost:localhost:1234\n") {
		t.Fatal("non-default URL")
	}
	if s, err := hex.DecodeString(NewMonitor(Options{}).opts.Nonce()); err != nil || len(s) != 16 {
		t.Fatal("nonce")
	}
}

func TestM8AliyunBalance(t *testing.T) {
	defer goleak.VerifyNone(t)
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		data, _ := io.ReadAll(r.Body)
		if r.Method != "POST" || r.URL.Path != "/" || len(data) != 0 || r.Header.Get("x-acs-action") != "QueryAccountBalance" ||
			r.Header.Get("x-acs-date") != "2026-01-02T03:04:05Z" || r.Header.Get("x-acs-signature-nonce") != testNonce ||
			!strings.HasPrefix(r.Header.Get("Authorization"), "ACS3-HMAC-SHA256 Credential=test-id,SignedHeaders="+testSigned+",Signature=") {
			t.Error("invalid request")
		}
		io.WriteString(w, `{"Success":true,"Code":"Success","Data":{"AvailableAmount":"1,234.56","AvailableCashAmount":"1,200.00","CreditAmount":"34.56","Currency":"CNY"}}`)
	}))
	defer srv.Close()
	m := NewMonitor(Options{Now: testNow, Nonce: func() string { return testNonce }})
	u := config.UpstreamConfig{Name: "ali", BaseURL: "https://dashscope.aliyuncs.com/v1", BillingAccessKeyID: "test-id"}
	if probeTarget(u).endpoint != "https://business.aliyuncs.com" {
		t.Fatal("default endpoint")
	}
	u.BillingEndpoint = srv.URL
	m.UpdateUpstreams([]config.UpstreamConfig{u, {Name: "local", BaseURL: srv.URL, APIKey: "test", BillingEndpoint: srv.URL}, {Name: "ds", BillingProvider: "deepseek", BillingEndpoint: srv.URL}})
	v := m.Refresh(t.Context(), true)
	if len(v) != 3 || v[0].Status != StatusUnconfigured || v[0].Error != "missing_aliyun_bss_credentials" || v[1].Status != StatusUnconfigured || v[2].Status != StatusUnsupported || hits.Load() != 0 {
		t.Fatal(v)
	}
	u.BillingAccessKeySecret = "test-secret"
	m.UpdateUpstreams([]config.UpstreamConfig{u})
	s := m.Refresh(t.Context(), false)[0]
	if hits.Load() != 1 || s.Status != StatusOK || !s.Available || s.LowBalance || s.Balance != 1234.56 || s.Currency != "CNY" || s.Details[0] != (BalanceDetail{Currency: "CNY", TotalBalance: 1234.56, CashBalance: 1200, CreditAmount: 34.56}) {
		t.Fatal(s)
	}
}

func TestM8DeepSeekBalance(t *testing.T) {
	defer goleak.VerifyNone(t)
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != "GET" || r.URL.Path != "/user/balance" || r.Header.Get("Authorization") != "Bearer test-token" || r.UserAgent() != "FluxGate" || r.Header.Get("Accept") != "application/json" {
			t.Error("invalid request")
		}
		switch hits.Add(1) {
		case 1:
			io.WriteString(w, `{"is_available":true,"balance_infos":[{"currency":"USD","total_balance":"1,000.20"},{"currency":"CNY","total_balance":"15.50","granted_balance":"5.00","topped_up_balance":"10.50"}]}`)
		case 2:
			io.WriteString(w, `{"is_available":false,"balance_infos":[{"currency":"EUR","total_balance":"100"},{"currency":"USD","total_balance":"7"}]}`)
		default:
			io.WriteString(w, `{"is_available":true,"balance_infos":[]}`)
		}
	}))
	defer srv.Close()
	now := testNow()
	m := NewMonitor(Options{Now: func() time.Time { return now }, CacheTTL: time.Minute})
	u := config.UpstreamConfig{Name: "test", BaseURL: srv.URL + "/v1", APIKey: "test-token", BillingProvider: "deepseek", LowBalanceThreshold: 16}
	m.UpdateUpstreams([]config.UpstreamConfig{u})
	s := m.Refresh(t.Context(), false)[0]
	if s.Status != StatusOK || !s.LowBalance || s.Balance != 15.5 || s.Currency != "CNY" || s.CheckedAtUnixMS != now.UnixMilli() || len(s.Details) != 2 ||
		s.Details[0].TotalBalance != 1000.2 || s.Details[1].GrantedBalance != 5 || s.Details[1].ToppedUpBalance != 10.5 {
		t.Fatal(s)
	}
	s.Details[0].TotalBalance = 0
	u.Weight, u.LowBalanceThreshold, u.TopUpURL = 9, 15.5, "https://example.org"
	m.UpdateUpstreams([]config.UpstreamConfig{u})
	now = now.Add(time.Minute - time.Nanosecond)
	s = m.Refresh(t.Context(), false)[0]
	if s.LowBalance || s.TopUpURL != u.TopUpURL || s.Details[0].TotalBalance != 1000.2 || hits.Load() != 1 {
		t.Fatal(s)
	}
	now = now.Add(time.Nanosecond)
	s = m.Refresh(t.Context(), false)[0]
	if s.Available || !s.LowBalance || s.Currency != "EUR" || s.Balance != 100 || hits.Load() != 2 {
		t.Fatal(s)
	}
	u.LowBalanceThreshold = 0
	m.UpdateUpstreams([]config.UpstreamConfig{u})
	s = m.Refresh(t.Context(), true)[0]
	if !s.LowBalance || !s.Available || s.Balance != 0 || s.Status != StatusOK || hits.Load() != 3 {
		t.Fatal(s)
	}
}

func TestM8SafeErrors(t *testing.T) {
	defer goleak.VerifyNone(t)
	var redirected atomic.Bool
	redirect := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { redirected.Store(true) }))
	defer redirect.Close()
	for i, tc := range []struct {
		provider   string
		status     int
		body, want string
	}{
		{"deepseek", 401, "test-token", "invalid_credentials"},
		{"deepseek", 401, strings.Repeat("x", 65537), "invalid_credentials"},
		{"deepseek", 403, "test-token", "invalid_credentials"},
		{"deepseek", 429, "test-token", "rate_limited"},
		{"deepseek", 500, "test-token", "upstream_error"},
		{"deepseek", 302, "", "upstream_error"},
		{"deepseek", 200, "{", "invalid_response"},
		{"deepseek", 200, strings.Repeat(" ", 65537), "invalid_response"},
		{"deepseek", 200, `{"is_available":true,"balance_infos":[{"currency":"CNY","total_balance":"NaN"}]}`, "invalid_response"},
		{"deepseek", 200, `{"is_available":true,"balance_infos":[{"currency":"CNY","total_balance":"1","granted_balance":"Inf"}]}`, "invalid_response"},
		{"aliyun_bss", 403, `{"Code":"InvalidAccessKeyId.NotFound","Message":"test-secret"}`, "invalid_credentials"},
		{"aliyun_bss", 200, `{"Success":false,"Code":"SignatureDoesNotMatch","Message":"test-secret"}`, "invalid_credentials"},
		{"aliyun_bss", 200, `{"Success":false,"Code":"Forbidden.RAM","Message":"test-id"}`, "permission_denied"},
		{"aliyun_bss", 400, `{"Code":"Throttling.User"}`, "rate_limited"},
		{"aliyun_bss", 503, "test-id", "upstream_error"},
		{"aliyun_bss", 200, "{}", "invalid_response"},
		{"aliyun_bss", 200, `{"Success":true,"Data":{"Currency":"CNY","AvailableAmount":"oops"}}`, "invalid_response"},
	} {
		t.Run(fmt.Sprint(i), func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Location", redirect.URL)
				w.WriteHeader(tc.status)
				io.WriteString(w, tc.body)
			}))
			defer srv.Close()
			m := NewMonitor(Options{})
			u := config.UpstreamConfig{Name: "test", BillingProvider: tc.provider, BillingEndpoint: srv.URL, APIKey: "test-token", BillingAccessKeyID: "test-id", BillingAccessKeySecret: "test-secret"}
			m.UpdateUpstreams([]config.UpstreamConfig{u})
			s := m.Refresh(t.Context(), true)[0]
			if s.Status != StatusError || s.LowBalance || s.Error != tc.want || s.Balance != 0 || s.Available || s.CheckedAtUnixMS == 0 {
				t.Fatal(s)
			}
		})
	}
	if redirected.Load() {
		t.Fatal("followed redirect")
	}
}
