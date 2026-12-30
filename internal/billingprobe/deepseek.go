package billingprobe

import (
	"context"
	"encoding/json"
	"net/http"
	"net/url"

	"github.com/fluxgate/fluxgate/internal/config"
)

func deepSeekEndpoint(u config.UpstreamConfig) string {
	if u.BillingEndpoint != "" {
		return u.BillingEndpoint
	}
	base, err := url.Parse(u.BaseURL)
	if err != nil {
		return ""
	}
	return base.Scheme + "://" + base.Host + "/user/balance"
}

func (m *Monitor) deepSeek(ctx context.Context, t target) (Snapshot, string) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, t.endpoint, nil)
	if err != nil {
		return Snapshot{}, "request_failed"
	}
	req.Header.Set("Authorization", "Bearer "+t.secret)
	raw, status, code := m.request(req)
	if code != "" {
		return Snapshot{}, code
	}
	if status != http.StatusOK {
		return Snapshot{}, httpError(status)
	}
	var body struct {
		Available *bool `json:"is_available"`
		Infos     []struct {
			Currency string       `json:"currency"`
			Total    string       `json:"total_balance"`
			Granted  detailAmount `json:"granted_balance"`
			ToppedUp detailAmount `json:"topped_up_balance"`
		} `json:"balance_infos"`
	}
	if json.Unmarshal(raw, &body) != nil || body.Available == nil || body.Infos == nil {
		return Snapshot{}, invalidResponse
	}
	s := Snapshot{Available: *body.Available}
	for i, v := range body.Infos {
		n, ok := amount(v.Total)
		if !ok || !validCurrency(v.Currency) {
			return Snapshot{}, invalidResponse
		}
		s.Details = append(s.Details, BalanceDetail{Currency: v.Currency, TotalBalance: n, GrantedBalance: float64(v.Granted), ToppedUpBalance: float64(v.ToppedUp)})
		if i == 0 || v.Currency == "CNY" {
			s.Currency, s.Balance = v.Currency, n
		}
	}
	return s, ""
}
