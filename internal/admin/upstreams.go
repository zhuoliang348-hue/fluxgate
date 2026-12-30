package admin

import (
	"net/http"

	pb "github.com/fluxgate/fluxgate/api/proto/control/v1"
	"github.com/fluxgate/fluxgate/internal/billingprobe"
	"github.com/fluxgate/fluxgate/internal/config"
	"github.com/fluxgate/fluxgate/internal/ledger"
	"github.com/fluxgate/fluxgate/internal/upstream"
)

// Explicit response allowlist. Neither secret references nor custom header
// values belong in the browser, including after an update.
func (a *api) list(_ *http.Request) (any, error) {
	live := a.hooks.Current()
	balances := make(map[string]*billingprobe.Snapshot, len(live.Upstreams))
	for _, s := range a.hooks.Billing.Snapshots() {
		balances[s.Upstream] = &s
	}
	items := make([]map[string]any, 0, len(live.Upstreams))
	for _, u := range live.Upstreams {
		state, ms, sampled := live.Health(u.Name)
		mask := ""
		if u.APIKey != "" {
			mask = "[REDACTED]"
		}
		items = append(items, map[string]any{
			"name": u.Name, "provider_type": u.ProviderType, "base_url": u.BaseURL, "models": u.Models,
			"model_map": u.ModelMap, "weight": u.Weight, "priority": u.Priority, "timeout_ms": u.Timeout.Milliseconds(),
			"enabled": u.IsEnabled(), "rpm_limit": u.RPMLimit, "tpm_limit": u.TPMLimit, "breaker_state": state,
			"ewma_ms": ms, "sampled": sampled, "has_api_key": mask != "", "api_key_masked": mask, "has_extra_headers": len(u.ExtraHeaders) > 0,
			"billing_provider": u.BillingProvider, "billing_endpoint": u.BillingEndpoint,
			"has_billing_credentials": u.BillingAccessKeyID != "" && u.BillingAccessKeySecret != "",
			"has_custom_topup_url":    u.TopUpURL != "",
			"low_balance_threshold":   u.LowBalanceThreshold, "topup_url": u.RechargeURL(), "balance": balances[u.Name],
		})
	}
	return map[string]any{"version": live.Version, "upstreams": items}, nil
}

func (a *api) balances(r *http.Request) (any, error) {
	var snapshots []billingprobe.Snapshot
	if r.Method == http.MethodPost {
		snapshots = a.hooks.Billing.Refresh(r.Context(), true)
	} else {
		snapshots = a.hooks.Billing.Snapshots()
	}
	stats, err := a.store.GetUsageStats(r.Context(), &pb.GetUsageStatsRequest{})
	if err != nil {
		return nil, err
	}
	return map[string]any{"balances": snapshots, "by_upstream": stats.ByUpstream}, nil
}

type input struct {
	Name             string            `json:"name"`
	Provider         string            `json:"provider_type"`
	Base             string            `json:"base_url"`
	Key              string            `json:"api_key"`
	Ref              string            `json:"api_key_ref"`
	Keep             bool              `json:"keep_existing_api_key"`
	Models           []string          `json:"models"`
	Mapping          map[string]string `json:"model_map"`
	Headers          map[string]string `json:"extra_headers"`
	Weight           int32             `json:"weight"`
	Priority         int32             `json:"priority"`
	Timeout          int64             `json:"timeout_ms"`
	RPM              int64             `json:"rpm_limit"`
	TPM              int64             `json:"tpm_limit"`
	Enabled          bool              `json:"enabled"`
	BillingProvider  string            `json:"billing_provider"`
	BillingEndpoint  string            `json:"billing_endpoint"`
	BillingID        string            `json:"billing_access_key_id"`
	BillingIDRef     string            `json:"billing_access_key_id_ref"`
	BillingSecret    string            `json:"billing_access_key_secret"`
	BillingSecretRef string            `json:"billing_access_key_secret_ref"`
	KeepBilling      bool              `json:"keep_existing_billing_credentials"`
	Threshold        float64           `json:"low_balance_threshold"`
	TopUpURL         string            `json:"topup_url"`
}

func (a *api) change(r *http.Request) (any, error) {
	a.writes.Lock()
	defer a.writes.Unlock()
	ctx := r.Context()
	live := a.hooks.Current()
	var seed []*pb.UpstreamRecord
	if live.Version == 0 {
		seed = a.hooks.Seeds()
	}
	name := r.PathValue("name")
	switch r.Method {
	case "PUT":
		v := input{Provider: "openai", Enabled: true}
		if decode(r, &v) != nil || v.Name != "" && v.Name != name || v.Key != "" && v.Ref != "" ||
			v.BillingID != "" && v.BillingIDRef != "" || v.BillingSecret != "" && v.BillingSecretRef != "" {
			return nil, ledger.ErrInvalid
		}
		if v.BillingIDRef == "" {
			v.BillingIDRef = v.BillingID
		}
		if v.BillingSecretRef == "" {
			v.BillingSecretRef = v.BillingSecret
		}
		if v.Ref == "" {
			v.Ref = v.Key
		}
		u := &pb.UpstreamRecord{
			Name: name, ProviderType: v.Provider, BaseUrl: v.Base, ApiKeyRef: v.Ref, Models: v.Models,
			ModelMap: v.Mapping, ExtraHeaders: v.Headers, Weight: v.Weight, Priority: v.Priority,
			TimeoutMs: v.Timeout, RpmLimit: v.RPM, TpmLimit: v.TPM, Enabled: v.Enabled,
			BillingProvider: v.BillingProvider, BillingEndpoint: v.BillingEndpoint,
			BillingAccessKeyIdRef: v.BillingIDRef, BillingAccessKeySecretRef: v.BillingSecretRef,
			LowBalanceThreshold: v.Threshold, TopupUrl: v.TopUpURL,
		}
		// Validate expanded references before committing. The store checks the
		// final enabled set under its own lock, across every gateway replica.
		candidate := upstream.FromRecord(u)
		candidate.Enabled = nil
		if _, err := config.ResolveUpstreams([]config.UpstreamConfig{candidate}); err != nil {
			return nil, ledger.ErrInvalid
		}
		if _, err := a.store.UpsertUpstream(ctx, &pb.UpsertUpstreamRequest{
			Upstream: u, KeepExistingApiKey: v.Keep, KeepExistingHeaders: v.Headers == nil,
			SeedIfEmpty: seed, KeepExistingBillingCredentials: v.KeepBilling,
		}); err != nil {
			return nil, err
		}
	case "DELETE":
		if _, err := a.store.DeleteUpstream(ctx, &pb.DeleteUpstreamRequest{Name: name, SeedIfEmpty: seed}); err != nil {
			return nil, err
		}
	}
	if err := a.sync(ctx); err != nil {
		return nil, err
	}
	return a.list(r)
}
