package app

import (
	"crypto/rand"
	"encoding/json"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

func TestM81AllInOneUpstreams(t *testing.T) {
	raw, err := os.ReadFile("../../configs/gateway.live.example.yaml")
	if err != nil {
		t.Fatal(err)
	}
	// Keep the real routing configuration but avoid external requests. Disable
	// background reload so we can check both YAML order and the stored topology.
	live := strings.NewReplacer(
		`metrics_listen_addr: "127.0.0.1:9100"`, `metrics_listen_addr: ""`,
		"provider_type: openai", "provider_type: openai\n    billing_provider: none",
		"upstreams:", "control: {sync_interval: 0s}\nupstreams:",
	).Replace(string(raw))
	const existing = `
  - name: local-mock
    provider_type: openai
    base_url: https://mock.example.org/v1
    api_key: "${MOCK_TEST_KEY}"
    models: [external]
    weight: 3
    timeout: 1m
`
	for _, tc := range []struct {
		name     string
		args     []string
		existing bool
		embedded bool
	}{
		{"live", nil, false, false},
		{"disabled", []string{"-mock-addr", ""}, false, false},
		{"append", []string{"-mock-addr", "127.0.0.1:0"}, false, true},
		{"replace named mock", []string{"-mock-addr", "127.0.0.1:0"}, true, true},
		{"keep external mock", []string{"-mock-addr", ""}, true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := live
			if tc.existing {
				// A disabled first entry must not prevent seeding the entire list.
				cfg = strings.Replace(cfg, "name: deepseek", "name: deepseek\n    enabled: false", 1) + existing
			}
			file := filepath.Join(t.TempDir(), "gateway.yaml")
			if err := os.WriteFile(file, []byte(cfg), 0600); err != nil {
				t.Fatal(err)
			}
			env := []string{"DEEPSEEK_API_KEY", "DASHSCOPE_API_KEY", "ALIYUN_BSS_ACCESS_KEY_ID", "ALIYUN_BSS_ACCESS_KEY_SECRET", "MOCK_TEST_KEY"}
			for _, key := range env {
				t.Setenv(key, rand.Text())
			}
			request := startAdminDemo(t, append([]string{"-config", file}, tc.args...)...)
			type upstream struct {
				Name    string
				BaseURL string `json:"base_url"`
				Models  []string
				Key     bool `json:"has_api_key"`
				Billing bool `json:"has_billing_credentials"`
				Enabled bool
				Weight  int
			}
			var mockURL string
			check := func(body string, reloaded bool) {
				t.Helper()
				for _, key := range env {
					if value := os.Getenv(key); strings.Contains(body, key) || value != "" && strings.Contains(body, value) {
						t.Fatal("admin exposed credential or reference")
					}
				}
				var data struct {
					Version   int
					Upstreams []upstream
				}
				if err := json.Unmarshal([]byte(body), &data); err != nil {
					t.Fatal(err)
				}
				items := make(map[string]upstream)
				for _, u := range data.Upstreams {
					items[u.Name] = u
				}
				ds, ali, mock := items["deepseek"], items["dashscope"], items["local-mock"]
				if reloaded != (data.Version > 0) {
					t.Fatal("unexpected topology version", data.Version)
				}
				if ds.BaseURL != "https://api.deepseek.com/v1" || !slices.Equal(ds.Models, []string{"chat-default", "deepseek-reasoner"}) ||
					ds.Key != (os.Getenv("DEEPSEEK_API_KEY") != "") || ds.Enabled != !tc.existing {
					t.Fatal("DeepSeek route or credential changed unexpectedly")
				}
				if ali.BaseURL != "https://dashscope.aliyuncs.com/compatible-mode/v1" || !slices.Equal(ali.Models, []string{"chat-default", "qwen-plus"}) ||
					ali.Key != (os.Getenv("DASHSCOPE_API_KEY") != "") || ali.Billing != (os.Getenv("ALIYUN_BSS_ACCESS_KEY_ID") != "") {
					t.Fatal("DashScope route or credentials changed unexpectedly")
				}
				if !tc.embedded && !tc.existing {
					if len(data.Upstreams) != 2 {
						t.Fatal("unexpected mock")
					}
					return
				}
				if len(data.Upstreams) != 3 || !reloaded && data.Upstreams[2].Name != "local-mock" || tc.existing && mock.Weight != 3 {
					t.Fatal("unexpected mock position or weight")
				}
				if !tc.embedded {
					if mock.BaseURL != "https://mock.example.org/v1" || !mock.Key || !slices.Equal(mock.Models, []string{"external"}) {
						t.Fatal("external mock changed")
					}
					return
				}
				if !strings.HasPrefix(mock.BaseURL, "http://127.0.0.1:") || mock.Key || !slices.Equal(mock.Models, []string{"mock-gpt"}) {
					t.Fatal("invalid embedded mock")
				}
				if reloaded && mock.BaseURL != mockURL {
					t.Fatal("mock listener lost on reload")
				}
				mockURL = mock.BaseURL
			}
			check(request("GET", "v1/upstreams"), false)
			// Rotate each input independently. These flags only change if the
			// stored records retained the correct references instead of literals.
			t.Setenv("DEEPSEEK_API_KEY", "")
			t.Setenv("ALIYUN_BSS_ACCESS_KEY_ID", "")
			t.Setenv("ALIYUN_BSS_ACCESS_KEY_SECRET", "")
			check(request("POST", "v1/upstreams/reload"), true)
			t.Setenv("DEEPSEEK_API_KEY", rand.Text())
			t.Setenv("DASHSCOPE_API_KEY", "")
			check(request("POST", "v1/upstreams/reload"), true)
			if tc.embedded {
				client := &http.Client{Timeout: time.Second}
				defer client.CloseIdleConnections()
				res, err := client.Get(mockURL + "/models")
				if err != nil {
					t.Fatal(err)
				}
				defer res.Body.Close()
				body, err := io.ReadAll(res.Body)
				if err != nil || res.StatusCode != 200 || !strings.Contains(string(body), "mock-gpt") {
					t.Fatal("mock listener unavailable")
				}
			}
		})
	}
}
