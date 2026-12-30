//go:build live

// Package live runs opt-in, billable provider checks through an HTTP gateway.
package live

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/fluxgate/fluxgate/internal/auth"
	"github.com/fluxgate/fluxgate/internal/billingprobe"
	"github.com/fluxgate/fluxgate/internal/config"
	"github.com/fluxgate/fluxgate/internal/ledger"
	"github.com/fluxgate/fluxgate/internal/proxy"
)

func TestLiveDeepSeekBalance(t *testing.T) {
	key := os.Getenv("DEEPSEEK_API_KEY")
	if key == "" {
		t.Skip("set DEEPSEEK_API_KEY to query the DeepSeek account balance")
	}
	checkLiveBalance(t, config.UpstreamConfig{Name: "deepseek", BaseURL: "https://api.deepseek.com/v1", APIKey: key})
}

func TestLiveAliyunBSSBalance(t *testing.T) {
	id, secret := os.Getenv("ALIYUN_BSS_ACCESS_KEY_ID"), os.Getenv("ALIYUN_BSS_ACCESS_KEY_SECRET")
	if id == "" || secret == "" {
		t.Skip("set ALIYUN_BSS_ACCESS_KEY_ID and ALIYUN_BSS_ACCESS_KEY_SECRET for QueryAccountBalance")
	}
	checkLiveBalance(t, config.UpstreamConfig{Name: "aliyun", BillingProvider: "aliyun_bss", BillingAccessKeyID: id, BillingAccessKeySecret: secret})
}

func checkLiveBalance(t *testing.T, u config.UpstreamConfig) {
	t.Helper()
	m := billingprobe.NewMonitor(billingprobe.Options{Timeout: 15 * time.Second})
	defer m.Wait()
	m.UpdateUpstreams([]config.UpstreamConfig{u})
	s := m.Refresh(t.Context(), true)[0]
	if s.Status != billingprobe.StatusOK || s.Currency == "" || s.CheckedAtUnixMS <= 0 {
		t.Fatalf("%s balance check failed (%s, %s)", u.Name, s.Status, s.Error)
	}
	for _, d := range s.Details {
		if d.Currency == s.Currency && d.TotalBalance == s.Balance {
			return
		}
	}
	t.Fatal("primary balance and currency not present in provider details")
}

func TestDeepSeek(t *testing.T) {
	if os.Getenv("DEEPSEEK_API_KEY") == "" {
		t.Skip("set DEEPSEEK_API_KEY to enable billable DeepSeek requests")
	}
	for _, stream := range []bool{false, true} {
		t.Run(fmt.Sprintf("stream=%t", stream), func(t *testing.T) { run(t, "chat-default", "deepseek", "deepseek-flash", stream, false) })
	}
}

func TestDeepSeekReasoner(t *testing.T) {
	if os.Getenv("DEEPSEEK_REASONER_TEST") != "1" || os.Getenv("DEEPSEEK_API_KEY") == "" {
		t.Skip("set DEEPSEEK_REASONER_TEST=1 and DEEPSEEK_API_KEY for reasoning checks")
	}
	for _, stream := range []bool{false, true} {
		t.Run(fmt.Sprintf("stream=%t", stream), func(t *testing.T) { run(t, "deepseek-reasoner", "deepseek", "deepseek-flash", stream, false) })
	}
}

func TestDashScope(t *testing.T) {
	if os.Getenv("DASHSCOPE_API_KEY") == "" {
		t.Skip("set DASHSCOPE_API_KEY to enable billable DashScope requests")
	}
	for _, stream := range []bool{false, true} {
		t.Run(fmt.Sprintf("stream=%t", stream), func(t *testing.T) { run(t, "qwen-plus", "dashscope", "qwen-plus", stream, false) })
	}
}

func TestFailover(t *testing.T) {
	if os.Getenv("DASHSCOPE_API_KEY") == "" {
		t.Skip("set DASHSCOPE_API_KEY for failover from an invalid DeepSeek credential")
	}
	run(t, "chat-default", "dashscope", "qwen-plus", true, true)
}

type output struct {
	Content   string `json:"content"`
	Reasoning string `json:"reasoning_content"`
}
type frame struct {
	Choices []struct {
		Message output `json:"message"`
		Delta   output `json:"delta"`
	} `json:"choices"`
	Usage *struct {
		Prompt     int64 `json:"prompt_tokens"`
		Completion int64 `json:"completion_tokens"`
		Total      int64 `json:"total_tokens"`
	} `json:"usage"`
	Error json.RawMessage `json:"error"`
}

func run(t *testing.T, logical, provider, physical string, stream, failover bool) {
	t.Helper()
	for _, k := range []string{"DEEPSEEK_API_KEY", "DASHSCOPE_API_KEY"} {
		if os.Getenv(k) == "" {
			t.Setenv(k, "unused")
		}
	}
	cfg, err := config.Load("../../configs/gateway.live.example.yaml")
	if err != nil {
		t.Fatal(err)
	}
	cfg.Server.MetricsListenAddr = ""
	cfg.Auth.Enabled = true
	attempts := "1"
	if failover {
		cfg.Upstreams[0].APIKey = "intentionally-invalid"
		attempts = "2"
	} else if provider == "deepseek" {
		cfg.Upstreams = cfg.Upstreams[:1]
	} else {
		cfg.Upstreams = cfg.Upstreams[1:]
	}
	const initial = 1_000_000
	db := ledger.NewMemStore()
	if err := db.SeedKey(t.Context(), auth.HashKey("live-client"), ledger.Key{TenantID: "live", KeyID: "test", BalanceMicros: initial}); err != nil {
		t.Fatal(err)
	}
	gw, err := proxy.NewServerWithOptions(cfg, slog.New(slog.DiscardHandler), proxy.Options{Store: db})
	if err != nil {
		t.Fatal(err)
	}
	defer gw.Shutdown(context.Background())
	server := httptest.NewServer(gw)
	defer server.Close()
	body := map[string]any{"model": logical, "stream": stream, "max_tokens": 128, "messages": []map[string]string{{"role": "user", "content": "What is 17 plus 24? Reply only with the number."}}}
	reason := logical == "deepseek-reasoner"
	if reason {
		body["thinking"] = map[string]string{"type": "enabled"}
		body["max_tokens"] = 1024
	}
	payload, err := json.Marshal(body)
	if err != nil {
		t.Fatal(err)
	}
	req, err := http.NewRequestWithContext(t.Context(), "POST", server.URL+"/v1/chat/completions", bytes.NewReader(payload))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer live-client")
	req.Header.Set("Content-Type", "application/json")
	start := time.Now()
	res, err := server.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	if res.StatusCode != 200 || res.Header.Get("X-FluxGate-Attempts") != attempts || res.Header.Get("X-FluxGate-Upstream") != provider || res.Header.Get("X-FluxGate-Upstream-Model") != physical {
		t.Fatalf("unexpected route or HTTP status %d (attempts %s)", res.StatusCode, res.Header.Get("X-FluxGate-Attempts"))
	}
	var ttft time.Duration
	var metered frame
	var content, reasoning bool
	consume := func(f frame) {
		if len(f.Error) > 0 && string(f.Error) != "null" {
			t.Fatal("provider error frame")
		}
		if f.Usage != nil {
			metered = f
		}
		for _, c := range f.Choices {
			out := c.Message
			if stream {
				out = c.Delta
			}
			content = content || out.Content != ""
			reasoning = reasoning || out.Reasoning != ""
			if ttft == 0 && (content || reasoning) {
				ttft = time.Since(start)
			}
		}
	}
	if stream {
		scanner := bufio.NewScanner(res.Body)
		scanner.Buffer(make([]byte, 4096), 8<<20)
		done := false
		for scanner.Scan() {
			data, ok := strings.CutPrefix(scanner.Text(), "data:")
			if !ok {
				continue
			}
			if strings.TrimSpace(data) == "[DONE]" {
				done = true
				break
			}
			var f frame
			if err := json.Unmarshal([]byte(data), &f); err != nil {
				t.Fatal(err)
			}
			consume(f)
		}
		if !done || scanner.Err() != nil || ttft <= 0 {
			t.Fatal("missing SSE completion or TTFT", scanner.Err())
		}
		t.Log("TTFT", ttft)
	} else {
		var f frame
		if err := json.NewDecoder(res.Body).Decode(&f); err != nil {
			t.Fatal(err)
		}
		consume(f)
	}
	u := metered.Usage
	if u == nil || u.Prompt <= 0 || u.Completion <= 0 || u.Total <= 0 || !content || reason && !reasoning {
		t.Fatal("missing provider output, usage or requested reasoning")
	}
	server.Close()
	if err := gw.Shutdown(t.Context()); err != nil {
		t.Fatal(err)
	}
	b, err := db.GetTenantBalance(t.Context(), "live")
	if err != nil || b.ReservedMicros != 0 || b.TotalSettledMicros != cfg.Pricing.Cost(logical, u.Prompt, u.Completion) || b.BalanceMicros+b.TotalSettledMicros != initial || b.UsageEventCount != 1 {
		t.Fatal(b, err)
	}
	t.Logf("usage=%d settled=%d difference=0", u.Total, b.TotalSettledMicros)
}
