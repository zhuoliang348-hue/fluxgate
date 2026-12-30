package upstream

import (
	"math"
	"testing"
	"time"
)

func TestM8ProviderDetection(t *testing.T) {
	const ds = "https://platform.deepseek.com/top_up"
	const ali = "https://account.aliyun.com/billing/recharge.htm"
	for _, tc := range []struct{ base, provider, key, want, link string }{
		{"https://api.deepseek.com/v1", "", "token", "deepseek", ds},
		{"https://API.DEEPSEEK.COM", "auto", "", "none", ds},
		{"https://a.deepseek.com", "none", "token", "none", ds},
		{"https://api.deepseek.com.bad.example", "", "token", "none", ""},
		{"https://dashscope-intl.aliyuncs.com/v1", "auto", "", "aliyun_bss", ali},
		{"https://business.aliyuncs.com", "", "", "none", ali},
		{"http://localhost", "deepseek", "", "deepseek", ds},
		{"http://localhost", "aliyun_bss", "", "aliyun_bss", ali},
		{"http://localhost", "", "key", "none", ""},
		{"%zz", "", "key", "none", ""},
	} {
		u := UpstreamConfig{BillingProvider: tc.provider, BaseURL: tc.base, APIKey: tc.key}
		if u.BalanceProvider() != tc.want || u.RechargeURL() != tc.link {
			t.Fatal(tc.base)
		}
	}
}

func TestM8BillingValidation(t *testing.T) {
	good := UpstreamConfig{Name: "a", ProviderType: "openai", BaseURL: "https://example.org", Models: []string{"m"}, Weight: 2, Timeout: time.Second,
		BillingProvider: "aliyun_bss", BillingEndpoint: "https://business.ap-southeast-1.aliyuncs.com", BillingAccessKeyID: "${TEST_ID}", BillingAccessKeySecret: "${TEST_SECRET}", TopUpURL: "http://example.org/pay?lang=en", LowBalanceThreshold: 3.1}
	u := FromRecord(good.Record())
	if Validate([]UpstreamConfig{u}) != nil || u.RechargeURL() != good.TopUpURL || u.BillingAccessKeySecret != good.BillingAccessKeySecret || u.LowBalanceThreshold != 3.1 {
		t.Fatal("round trip")
	}
	for _, bad := range []string{"javascript:alert(1)", "data:text/html,unsafe", "//example.org", "http://", "https://x:70000", "https://u:p@example.org", "https://x/a\r", "https://x/\u007f"} {
		b := u
		b.BillingEndpoint = bad
		if Validate([]UpstreamConfig{b}) == nil {
			t.Fatal("endpoint", bad)
		}
		b = u
		b.TopUpURL = bad
		if Validate([]UpstreamConfig{b}) == nil {
			t.Fatal("link", bad)
		}
	}
	for i, mutate := range []func(*UpstreamConfig){
		func(u *UpstreamConfig) { u.BillingProvider = "unknown" },
		func(u *UpstreamConfig) { u.BillingAccessKeyID = "" },
		func(u *UpstreamConfig) { u.BillingAccessKeySecret = " " },
		func(u *UpstreamConfig) { u.BillingAccessKeyID = "test\x00" },
		func(u *UpstreamConfig) { u.LowBalanceThreshold = -1 },
		func(u *UpstreamConfig) { u.LowBalanceThreshold = math.NaN() },
		func(u *UpstreamConfig) { u.LowBalanceThreshold = math.Inf(1) },
	} {
		b := u
		mutate(&b)
		if Validate([]UpstreamConfig{b}) == nil {
			t.Fatal(i)
		}
	}
}
