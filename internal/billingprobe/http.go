package billingprobe

import (
	"encoding/json"
	"io"
	"math"
	"net/http"
	"strconv"
	"strings"
)

const invalidResponse = "invalid_response"

func (m *Monitor) request(req *http.Request) ([]byte, int, string) {
	req.Header.Set("User-Agent", "FluxGate")
	req.Header.Set("Accept", "application/json")
	resp, err := m.client.Do(req)
	if err != nil {
		return nil, 0, "request_failed"
	}
	defer resp.Body.Close()
	const maxSize = 64 << 10
	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxSize+1))
	// Preserve an authoritative HTTP failure even if its body is truncated
	// or too large to decode. Never return a fragment of that body.
	if resp.StatusCode != http.StatusOK && (err != nil || len(raw) > maxSize) {
		return nil, resp.StatusCode, httpError(resp.StatusCode)
	}
	if err != nil {
		return nil, 0, "request_failed"
	}
	if len(raw) > maxSize {
		return nil, resp.StatusCode, invalidResponse
	}
	return raw, resp.StatusCode, ""
}

func httpError(status int) string {
	switch status {
	case http.StatusUnauthorized, http.StatusForbidden:
		return "invalid_credentials"
	case http.StatusTooManyRequests:
		return "rate_limited"
	default:
		return "upstream_error"
	}
}

// The providers encode monetary amounts as decimal strings, sometimes grouped.
func amount(s string) (float64, bool) {
	v, err := strconv.ParseFloat(strings.ReplaceAll(s, ",", ""), 64)
	return v, err == nil && !math.IsNaN(v) && !math.IsInf(v, 0)
}

// Optional detail amounts default to zero only when absent.
type detailAmount float64

func (v *detailAmount) UnmarshalJSON(raw []byte) error {
	var s string
	if err := json.Unmarshal(raw, &s); err != nil {
		return err
	}
	n, ok := amount(s)
	if !ok {
		return strconv.ErrSyntax
	}
	*v = detailAmount(n)
	return nil
}

// Currency is the only provider string promoted to a metric label.
func validCurrency(s string) bool {
	return len(s) == 3 && !strings.ContainsFunc(s, func(r rune) bool { return r < 'A' || r > 'Z' })
}
