package upstream

import (
	"errors"
	"math"
	"net/url"
	"strings"
	"unicode"
)

func hostname(raw string) string {
	u, err := url.Parse(raw)
	if err != nil {
		return ""
	}
	return strings.ToLower(u.Hostname())
}

// BalanceProvider never sends an inference token to an unrecognized host by default.
func (u UpstreamConfig) BalanceProvider() string {
	if u.BillingProvider != "" && u.BillingProvider != "auto" {
		return u.BillingProvider
	}
	host := hostname(u.BaseURL)
	switch {
	case strings.HasSuffix(host, ".deepseek.com") && u.APIKey != "":
		return "deepseek"
	case strings.Contains(host, "dashscope") && strings.HasSuffix(host, ".aliyuncs.com"):
		return "aliyun_bss"
	}
	return "none"
}

func DefaultTopUpURL(provider, baseURL string) string {
	const deepseek = "https://platform.deepseek.com/top_up"
	const aliyun = "https://account.aliyun.com/billing/recharge.htm"
	switch provider {
	case "deepseek":
		return deepseek
	case "aliyun_bss":
		return aliyun
	}
	host := hostname(baseURL)
	switch {
	case strings.HasSuffix(host, ".deepseek.com"):
		return deepseek
	case strings.HasSuffix(host, ".aliyuncs.com"):
		return aliyun
	}
	return ""
}

func (u UpstreamConfig) RechargeURL() string {
	if u.TopUpURL != "" {
		return u.TopUpURL
	}
	return DefaultTopUpURL(u.BillingProvider, u.BaseURL)
}

func validBillingURL(raw string) bool {
	u, err := url.Parse(raw)
	return err == nil && (u.Scheme == "https" || u.Scheme == "http") && u.Hostname() != "" && u.User == nil &&
		!strings.ContainsAny(raw, "\\") && !strings.ContainsFunc(raw, unicode.IsControl) && !strings.ContainsFunc(raw, unicode.IsSpace) &&
		!strings.HasSuffix(u.Host, ":") && (u.Port() == "" || validPort(u.Port()))
}

func (u UpstreamConfig) validateBilling() error {
	switch u.BillingProvider {
	case "", "auto", "none", "deepseek", "aliyun_bss":
	default:
		return errors.New("billing_provider must be auto, none, deepseek or aliyun_bss")
	}
	if u.BillingEndpoint != "" && !validBillingURL(u.BillingEndpoint) {
		return errors.New("billing_endpoint requires an HTTP(S) URL without credentials")
	}
	if u.TopUpURL != "" && !validBillingURL(u.TopUpURL) {
		return errors.New("topup_url requires an HTTP(S) URL without credentials")
	}
	if (u.BillingAccessKeyID == "") != (u.BillingAccessKeySecret == "") {
		return errors.New("billing access key ID and secret must be supplied together")
	}
	for _, v := range []string{u.BillingAccessKeyID, u.BillingAccessKeySecret} {
		if strings.ContainsFunc(v, unicode.IsSpace) || strings.ContainsFunc(v, unicode.IsControl) {
			return errors.New("invalid billing credential")
		}
	}
	if x := u.LowBalanceThreshold; x < 0 || math.IsNaN(x) || math.IsInf(x, 0) {
		return errors.New("low_balance_threshold must be finite and non-negative")
	}
	return nil
}
