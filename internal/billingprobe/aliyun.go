package billingprobe

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"time"
)

const algorithm = "ACS3-HMAC-SHA256"
const signedHeaders = "host;x-acs-action;x-acs-content-sha256;x-acs-date;x-acs-signature-nonce;x-acs-version"

func digest(s string) string {
	sum := sha256.Sum256([]byte(s))
	return hex.EncodeToString(sum[:])
}

func canonicalQuery(query string) (string, error) {
	values, err := url.ParseQuery(query)
	if err != nil {
		return "", err
	}
	escape := func(s string) string { return strings.ReplaceAll(url.QueryEscape(s), "+", "%20") }
	var pairs []string
	for k, vs := range values {
		for _, v := range vs {
			pairs = append(pairs, escape(k)+"="+escape(v))
		}
	}
	slices.Sort(pairs)
	return strings.Join(pairs, "&"), nil
}

// QueryAccountBalance is an RPC API with no parameters or payload. The host
// includes any explicit port, just as Go sends it on the wire.
func signAliyun(req *http.Request, id, secret string, now time.Time, nonce string) (string, error) {
	if req.URL.Path == "" {
		req.URL.Path = "/"
	}
	query, err := canonicalQuery(req.URL.RawQuery)
	if err != nil {
		return "", err
	}
	payload := digest("")
	req.Header.Set("x-acs-action", "QueryAccountBalance")
	req.Header.Set("x-acs-version", "2017-12-14")
	req.Header.Set("x-acs-date", now.UTC().Format("2006-01-02T15:04:05Z"))
	req.Header.Set("x-acs-signature-nonce", nonce)
	req.Header.Set("x-acs-content-sha256", payload)
	var headers strings.Builder
	for name := range strings.SplitSeq(signedHeaders, ";") {
		value := req.Header.Get(name)
		if name == "host" {
			value = req.URL.Host
		}
		headers.WriteString(name + ":" + value + "\n")
	}
	canonical := strings.Join([]string{req.Method, req.URL.EscapedPath(), query, headers.String(), signedHeaders, payload}, "\n")
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write([]byte(algorithm + "\n" + digest(canonical)))
	req.Header.Set("Authorization", algorithm+" Credential="+id+",SignedHeaders="+signedHeaders+",Signature="+hex.EncodeToString(mac.Sum(nil)))
	return canonical, nil
}

func aliyunError(status int, code string) string {
	family, _, _ := strings.Cut(code, ".")
	switch family {
	case "InvalidAccessKeyId", "InvalidAccessKeySecret", "SignatureDoesNotMatch", "InvalidSignature":
		return "invalid_credentials"
	case "Forbidden", "NoPermission", "UnauthorizedOperation":
		return "permission_denied"
	case "Throttling", "ThrottlingException":
		return "rate_limited"
	}
	return httpError(status)
}

func (m *Monitor) aliyun(ctx context.Context, t target) (Snapshot, string) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, t.endpoint, nil)
	if err != nil {
		return Snapshot{}, "request_failed"
	}
	if _, err = signAliyun(req, t.id, t.secret, m.opts.Now(), m.opts.Nonce()); err != nil {
		return Snapshot{}, "request_failed"
	}
	raw, status, code := m.request(req)
	if code != "" {
		return Snapshot{}, code
	}
	var body struct {
		Code    string
		Success *bool
		Data    struct {
			AvailableAmount                   string
			AvailableCashAmount, CreditAmount detailAmount
			Currency                          string
		}
	}
	err = json.Unmarshal(raw, &body)
	if status != http.StatusOK {
		return Snapshot{}, aliyunError(status, body.Code)
	}
	if err != nil || body.Success == nil {
		return Snapshot{}, invalidResponse
	}
	if !*body.Success {
		return Snapshot{}, aliyunError(status, body.Code)
	}
	d := body.Data
	n, ok := amount(d.AvailableAmount)
	if !ok || !validCurrency(d.Currency) {
		return Snapshot{}, invalidResponse
	}
	detail := BalanceDetail{Currency: d.Currency, TotalBalance: n, CashBalance: float64(d.AvailableCashAmount), CreditAmount: float64(d.CreditAmount)}
	return Snapshot{Currency: d.Currency, Balance: n, Available: n > 0, Details: []BalanceDetail{detail}}, ""
}
