package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestM7AdminConfig(t *testing.T) {
	c := example(t)
	if c.Admin.Enabled || c.Control.SyncInterval != 5*time.Second {
		t.Fatal("unsafe defaults")
	}
	c.Admin.Enabled = true
	for _, token := range []string{"", "short", "0123456789012345\n"} {
		c.Admin.Token = token
		if c.Validate() == nil {
			t.Fatal("accepted invalid token")
		}
	}
	c.Admin.Token = "0123456789012345"
	c.Server.MetricsListenAddr = ":8911"
	for _, a := range []string{"bad", "localhost:8081", "127.0.0.1:8911"} {
		c.Admin.ListenAddr = a
		if c.Validate() == nil {
			t.Fatal(a)
		}
	}
	c.Admin.ListenAddr = "127.0.0.1:8082"
	c.Control.SyncInterval = -1
	if c.Validate() == nil {
		t.Fatal("negative interval")
	}
	c.Control.SyncInterval = 0
	if c.Validate() != nil || c.Redacted().Admin.Token != "[REDACTED]" {
		t.Fatal("valid config")
	}
	u := c.Upstreams[0]
	t.Setenv("M7_MODEL", "dynamic")
	u.Models = []string{"${M7_MODEL}"}
	u.ModelMap = map[string]string{"${M7_MODEL}": "${M7_MODEL}-real"}
	out, err := ResolveUpstreams([]UpstreamConfig{u})
	if err != nil || out[0].ModelMap["dynamic"] != "dynamic-real" || u.Models[0] == "dynamic" {
		t.Fatal(err)
	}
	u.APIKey = "${M7_UNSET_FOR_TESTS}"
	if _, err = ResolveUpstreams([]UpstreamConfig{u}); err == nil {
		t.Fatal("missing reference")
	}
	u.APIKey = ""
	u.Weight = 0
	if _, err = ResolveUpstreams([]UpstreamConfig{u}); err == nil {
		t.Fatal("invalid weight")
	}
}

func TestM7SeedReferences(t *testing.T) {
	t.Setenv("M7_CREDENTIAL", "first")
	t.Setenv("FLUXGATE_ADMIN_TOKEN", "0123456789012345")
	raw, err := os.ReadFile("../../configs/gateway.example.yaml")
	if err != nil {
		t.Fatal(err)
	}
	s := strings.Replace(strings.ReplaceAll(string(raw), "\r\n", "\n"), `api_key: ""`, `api_key: "${M7_CREDENTIAL}"
    extra_headers: {X-Access: "${M7_CREDENTIAL}", X-Region: "west"}`, 1)

	s = strings.Replace(s, "admin:\n  enabled: false\n  # token:", "admin:\n  enabled: true\n  token:", 1)
	file := filepath.Join(t.TempDir(), "test.yaml")
	if err = os.WriteFile(file, []byte(s), 0600); err != nil {
		t.Fatal(err)
	}
	c, err := Load(file)
	if err != nil {
		t.Fatal(err)
	}
	if c.Admin.Token != os.Getenv("FLUXGATE_ADMIN_TOKEN") || c.Upstreams[0].APIKey != "first" {
		t.Fatal("not expanded")
	}
	record := c.UpstreamSeeds()[0]
	if record.ApiKeyRef != "${M7_CREDENTIAL}" || record.ExtraHeaders["X-Access"] != "${M7_CREDENTIAL}" || record.ExtraHeaders["X-Region"] != "west" {
		t.Fatal("lost reference")
	}
	if c.Redacted().UpstreamSeeds()[0].ApiKeyRef != "[REDACTED]" {
		t.Fatal("redaction")
	}
}
