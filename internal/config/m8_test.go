package config

import (
	"crypto/rand"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/fluxgate/fluxgate/internal/upstream"
)

func TestM8SeedReferences(t *testing.T) {
	id, secret := rand.Text(), rand.Text()
	t.Setenv("M8_API_KEY", rand.Text())
	t.Setenv("M8_ID", id)
	t.Setenv("M8_SECRET", secret)
	raw, err := os.ReadFile("../../configs/gateway.example.yaml")
	if err != nil {
		t.Fatal(err)
	}
	file := filepath.Join(t.TempDir(), "m8.yaml")
	cfg := strings.Replace(string(raw), `api_key: ""`, `api_key: "${M8_API_KEY}"
    billing_access_key_id: "${M8_ID}"
    billing_access_key_secret: "${M8_SECRET}"`, 1)
	if err = os.WriteFile(file, []byte(cfg), 0600); err != nil {
		t.Fatal(err)
	}
	c, err := Load(file)
	if err != nil {
		t.Fatal(err)
	}
	if c.Upstreams[0].BillingAccessKeyID != id || c.Upstreams[0].BillingAccessKeySecret != secret {
		t.Fatal("credentials not expanded")
	}
	safe := c.Redacted().UpstreamSeeds()[0]
	if safe.BillingAccessKeyIdRef != "[REDACTED]" || safe.BillingAccessKeySecretRef != "[REDACTED]" {
		t.Fatal("redaction")
	}
	if c.UpstreamSeeds()[0].ApiKeyRef != "${M8_API_KEY}" {
		t.Fatal("missing API key reference")
	}
	c.ClearUpstreamAPIKey(0)
	seed := c.UpstreamSeeds()[0]
	if c.Upstreams[0].APIKey != "" || seed.ApiKeyRef != "" {
		t.Fatal("cleared API key restored by seeding")
	}
	if seed.BillingAccessKeyIdRef != "${M8_ID}" || seed.BillingAccessKeySecretRef != "${M8_SECRET}" || strings.Contains(seed.String(), secret) || strings.Contains(seed.String(), id) {
		t.Fatal("plaintext seed")
	}
	t.Setenv("M8_SECRET", "rotated")
	u := upstream.FromRecord(seed)
	got, err := ResolveUpstreams([]UpstreamConfig{u})
	if err != nil || got[0].BillingAccessKeySecret != "rotated" {
		t.Fatal("credential rotation")
	}
	for _, v := range []string{"invalid value", "", "${BAD!}"} {
		t.Setenv("M8_SECRET", v)
		if _, err := ResolveUpstreams([]UpstreamConfig{u}); err == nil || strings.Contains(err.Error(), id) {
			t.Fatal("invalid or unsafe expansion")
		}
	}
}

func TestM8BillingDefaults(t *testing.T) {
	t.Setenv("DEEPSEEK_API_KEY", "test")
	t.Setenv("DASHSCOPE_API_KEY", "test")
	t.Setenv("ALIYUN_BSS_ACCESS_KEY_ID", "")
	t.Setenv("ALIYUN_BSS_ACCESS_KEY_SECRET", "")
	c, err := Load("../../configs/gateway.live.example.yaml")
	if err != nil {
		t.Fatal(err)
	}
	if c.UpstreamBilling != (UpstreamBillingConfig{PollInterval: 5 * time.Minute, Timeout: 10 * time.Second, CacheTTL: time.Minute}) || c.Upstreams[1].BillingAccessKeyID != "" {
		t.Fatal("unexpected billing defaults")
	}
	c.UpstreamBilling = UpstreamBillingConfig{Timeout: time.Second}
	if err := c.Validate(); err != nil {
		t.Fatal(err)
	}
	for _, bad := range []UpstreamBillingConfig{{}, {Timeout: -1}, {Timeout: 1, PollInterval: -1}, {Timeout: 1, CacheTTL: -1}} {
		c.UpstreamBilling = bad
		if c.Validate() == nil {
			t.Fatal(bad)
		}
	}
}

func TestM81OptionalBillingCredentials(t *testing.T) {
	t.Setenv("DEEPSEEK_API_KEY", rand.Text())
	t.Setenv("DASHSCOPE_API_KEY", rand.Text())
	const idEnv, secretEnv = "ALIYUN_BSS_ACCESS_KEY_ID", "ALIYUN_BSS_ACCESS_KEY_SECRET"
	for _, tc := range []struct{ name, id, secret string }{
		{"absent", "", ""},
		{"configured", rand.Text(), rand.Text()},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv(idEnv, tc.id)
			t.Setenv(secretEnv, tc.secret)
			if tc.id == "" {
				for _, name := range []string{idEnv, secretEnv} {
					if err := os.Unsetenv(name); err != nil {
						t.Fatal(err)
					}
				}
			}
			cfg, err := Load("../../configs/gateway.live.example.yaml")
			if err != nil {
				t.Fatal(err)
			}
			u := cfg.Upstreams[1]
			if u.Name != "dashscope" || u.BalanceProvider() != "aliyun_bss" || u.BillingAccessKeyID != tc.id || u.BillingAccessKeySecret != tc.secret {
				t.Fatal("unexpected DashScope billing configuration")
			}
			seeds := cfg.UpstreamSeeds()
			if cfg.Upstreams[0].APIKey != os.Getenv("DEEPSEEK_API_KEY") || u.APIKey != os.Getenv("DASHSCOPE_API_KEY") ||
				seeds[0].ApiKeyRef != "${DEEPSEEK_API_KEY}" || seeds[1].ApiKeyRef != "${DASHSCOPE_API_KEY}" {
				t.Fatal("incorrect inference credentials or references")
			}
			seed := seeds[1]
			if seed.BillingAccessKeyIdRef != "${ALIYUN_BSS_ACCESS_KEY_ID:-}" || seed.BillingAccessKeySecretRef != "${ALIYUN_BSS_ACCESS_KEY_SECRET:-}" {
				t.Fatal("optional billing references lost")
			}
		})
	}
}
