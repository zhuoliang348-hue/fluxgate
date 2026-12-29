package upstream

import (
	"testing"
	"time"
)

func TestM7ProviderValidation(t *testing.T) {
	valid := UpstreamConfig{Name: "a", ProviderType: "openai", BaseURL: "https://example.org:443", APIKey: "ref", Models: []string{"m"}, Weight: 2, Timeout: time.Second, ModelMap: map[string]string{"m": "x"}, ExtraHeaders: map[string]string{"X-Region": "test"}}
	cfg := FromRecord(valid.Record())
	if Validate([]UpstreamConfig{cfg}) != nil || cfg.UpstreamModel("m") != "x" || cfg.UpstreamModel("n") != "n" {
		t.Fatal(cfg)
	}
	if Validate(nil) == nil || Validate([]UpstreamConfig{cfg, cfg}) == nil {
		t.Fatal("empty or duplicate")
	}
	for i, change := range []func(*UpstreamConfig){
		func(u *UpstreamConfig) { u.Enabled = new(false) }, func(u *UpstreamConfig) { u.RPMLimit = -1 },
		func(u *UpstreamConfig) { u.Weight = 0 }, func(u *UpstreamConfig) { u.Timeout = 0 }, func(u *UpstreamConfig) { u.ProviderType = "unknown" },
		func(u *UpstreamConfig) { u.BaseURL = "ftp://example.org" }, func(u *UpstreamConfig) { u.Models = nil }, func(u *UpstreamConfig) { u.Models = []string{""} },
		func(u *UpstreamConfig) { u.ModelMap = map[string]string{"m": ""} }, func(u *UpstreamConfig) { u.ExtraHeaders = map[string]string{"Host": "bad"} },
		func(u *UpstreamConfig) { u.ExtraHeaders = map[string]string{"X": "bad\n"} },
	} {
		u := cfg
		change(&u)
		if Validate([]UpstreamConfig{u}) == nil {
			t.Fatal(i)
		}
	}
}
