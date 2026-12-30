// Package upstream shares provider validation between the ledger and data planes.
package upstream

import (
	"errors"
	"fmt"
	"math"
	"net/url"
	"strconv"
	"strings"
	"time"

	pb "github.com/fluxgate/fluxgate/api/proto/control/v1"
	"golang.org/x/net/http/httpguts"
)

type UpstreamConfig struct {
	Enabled                *bool             `yaml:"enabled"`
	RPMLimit               int64             `yaml:"rpm_limit"`
	TPMLimit               int64             `yaml:"tpm_limit"`
	ModelMap               map[string]string `yaml:"model_map"`
	ExtraHeaders           map[string]string `yaml:"extra_headers"`
	Name                   string            `yaml:"name"`
	ProviderType           string            `yaml:"provider_type"`
	BaseURL                string            `yaml:"base_url"`
	APIKey                 string            `yaml:"api_key"`
	Models                 []string          `yaml:"models"`
	Weight                 int               `yaml:"weight"`
	Priority               int               `yaml:"priority"`
	Timeout                time.Duration     `yaml:"timeout"`
	BillingProvider        string            `yaml:"billing_provider"`
	BillingEndpoint        string            `yaml:"billing_endpoint"`
	BillingAccessKeyID     string            `yaml:"billing_access_key_id"`
	BillingAccessKeySecret string            `yaml:"billing_access_key_secret"`
	LowBalanceThreshold    float64           `yaml:"low_balance_threshold"`
	TopUpURL               string            `yaml:"topup_url"`
}

func validPort(s string) bool {
	n, err := strconv.ParseUint(s, 10, 16)
	return err == nil && n != 0
}

func (u UpstreamConfig) IsEnabled() bool { return u.Enabled == nil || *u.Enabled }

func Validate(cfgs []UpstreamConfig) error {
	if len(cfgs) == 0 {
		return errors.New("upstreams must contain at least one provider")
	}
	active := false
	seen := make(map[string]bool)
	for i, u := range cfgs {
		if strings.TrimSpace(u.Name) == "" || !httpguts.ValidHeaderFieldValue(u.Name) || seen[u.Name] {
			return fmt.Errorf("upstreams[%d].name must be non-empty and unique", i)
		}
		seen[u.Name] = true
		active = active || u.IsEnabled()
		if err := u.validateOptions(); err != nil {
			return fmt.Errorf("upstreams[%d]: %w", i, err)
		}
		if u.ProviderType != "openai" {
			return fmt.Errorf("upstreams[%d].provider_type must be openai", i)
		}
		base, err := url.Parse(u.BaseURL)
		if err != nil || (base.Scheme != "http" && base.Scheme != "https") || base.Hostname() == "" ||
			base.User != nil || base.RawQuery != "" || base.ForceQuery || base.Fragment != "" ||
			strings.HasSuffix(base.Host, ":") || (base.Port() != "" && !validPort(base.Port())) {
			return fmt.Errorf("upstreams[%d].base_url must be an HTTP(S) URL without credentials, query or fragment", i)
		}
		if u.Timeout <= 0 {
			return fmt.Errorf("upstreams[%d].timeout must be positive", i)
		}
		if u.Weight <= 0 || u.Priority < 0 {
			return fmt.Errorf("upstreams[%d] requires weight > 0 and priority >= 0", i)
		}
		if len(u.Models) == 0 {
			return fmt.Errorf("upstreams[%d].models cannot be empty", i)
		}
		for _, model := range u.Models {
			if model == "" || strings.TrimSpace(model) != model || !httpguts.ValidHeaderFieldValue(model) {
				return fmt.Errorf("upstreams[%d].models contains invalid name", i)
			}
		}
	}
	if !active {
		return errors.New("upstreams require at least one enabled provider")
	}
	return nil
}

func (u UpstreamConfig) validateOptions() error {
	if err := u.validateBilling(); err != nil {
		return err
	}
	if u.RPMLimit < 0 || u.RPMLimit > 1e10 || u.TPMLimit < 0 || u.TPMLimit > 1e10 {
		return errors.New("rpm_limit and tpm_limit must be in [0,1e10]")
	}
	for k, v := range u.ModelMap {
		if strings.TrimSpace(k) == "" || strings.TrimSpace(v) == "" || !httpguts.ValidHeaderFieldValue(k) || !httpguts.ValidHeaderFieldValue(v) {
			return errors.New("invalid model_map")
		}
	}
	for k, v := range u.ExtraHeaders {
		if !httpguts.ValidHeaderFieldName(k) || !httpguts.ValidHeaderFieldValue(v) || strings.TrimSpace(v) == "" {
			return errors.New("invalid extra_headers")
		}
		switch strings.ToLower(k) {
		case "host", "content-length", "transfer-encoding":
			return errors.New("extra_headers cannot override HTTP framing")
		}
	}
	return nil
}

func (u UpstreamConfig) UpstreamModel(logical string) string {
	if name := u.ModelMap[logical]; name != "" {
		return name
	}
	return logical
}

func (u UpstreamConfig) Record() *pb.UpstreamRecord {
	return &pb.UpstreamRecord{
		Name: u.Name, ProviderType: u.ProviderType, BaseUrl: u.BaseURL, ApiKeyRef: u.APIKey,
		Models: u.Models, ModelMap: u.ModelMap, ExtraHeaders: u.ExtraHeaders, Weight: int32(u.Weight),
		Priority: int32(u.Priority), TimeoutMs: u.Timeout.Milliseconds(), RpmLimit: u.RPMLimit,
		TpmLimit: u.TPMLimit, Enabled: u.IsEnabled(),
		BillingProvider: u.BillingProvider, BillingEndpoint: u.BillingEndpoint,
		BillingAccessKeyIdRef: u.BillingAccessKeyID, BillingAccessKeySecretRef: u.BillingAccessKeySecret,
		LowBalanceThreshold: u.LowBalanceThreshold, TopupUrl: u.TopUpURL,
	}
}

func FromRecord(u *pb.UpstreamRecord) UpstreamConfig {
	var timeout time.Duration
	if u.TimeoutMs > 0 && u.TimeoutMs <= math.MaxInt64/int64(time.Millisecond) {
		timeout = time.Duration(u.TimeoutMs) * time.Millisecond
	}
	return UpstreamConfig{
		Name: u.Name, ProviderType: u.ProviderType, BaseURL: u.BaseUrl, APIKey: u.ApiKeyRef,
		Models: u.Models, ModelMap: u.ModelMap, ExtraHeaders: u.ExtraHeaders, Weight: int(u.Weight),
		Priority: int(u.Priority), Timeout: timeout, RPMLimit: u.RpmLimit, TPMLimit: u.TpmLimit,
		Enabled:         new(u.Enabled),
		BillingProvider: u.BillingProvider, BillingEndpoint: u.BillingEndpoint,
		BillingAccessKeyID: u.BillingAccessKeyIdRef, BillingAccessKeySecret: u.BillingAccessKeySecretRef,
		LowBalanceThreshold: u.LowBalanceThreshold, TopUpURL: u.TopupUrl,
	}
}
