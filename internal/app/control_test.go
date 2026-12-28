package app

import (
	"context"
	"errors"
	"flag"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/fluxgate/fluxgate/internal/auth"
	"github.com/fluxgate/fluxgate/internal/ledger"
	"go.uber.org/goleak"
)

func TestControlCommand(t *testing.T) {
	defer goleak.VerifyNone(t)
	t.Setenv("FLUXGATE_PG_DSN", "")
	t.Setenv("FLUXGATE_BOOTSTRAP_KEY_HASH", "")
	ctx := t.Context()
	if err := Control(ctx, []string{"-help"}); !errors.Is(err, flag.ErrHelp) {
		t.Fatal(err)
	}
	if err := Control(ctx, []string{"-listen", "invalid"}); err == nil {
		t.Fatal("invalid address")
	}
	t.Setenv("FLUXGATE_BOOTSTRAP_KEY_HASH", "raw")
	if err := Control(ctx, nil); err != ledger.ErrInvalid {
		t.Fatal(err)
	}
	hash := strings.Repeat("a", 64)
	t.Setenv("FLUXGATE_BOOTSTRAP_KEY_HASH", hash)
	s := ledger.NewMemStore()
	if err := seedDemo(ctx, s); err != nil {
		t.Fatal(err)
	}
	k, err := s.ValidateAPIKey(ctx, hash)
	if err != nil {
		t.Fatal(err)
	}
	k.Revoked = true
	if err := s.SeedKey(ctx, hash, k); err != nil {
		t.Fatal(err)
	}
	if err := seedDemo(ctx, s); err != nil {
		t.Fatal(err)
	}
	if got, err := s.ValidateAPIKey(ctx, hash); err != nil || !got.Revoked {
		t.Fatal("restart re-enabled demo key")
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	t.Setenv("FLUXGATE_BOOTSTRAP_KEY_HASH", "")
	if err := Control(canceled, []string{"-listen", "127.0.0.1:0"}); err != nil {
		t.Fatal(err)
	}
}

func TestAuthenticatedAllInOne(t *testing.T) {
	defer goleak.VerifyNone(t)
	raw, err := os.ReadFile(example)
	if err != nil {
		t.Fatal(err)
	}
	// Write the same opt-in config described by the quick start.
	path := filepath.Join(t.TempDir(), "gateway.yaml")
	if err = os.WriteFile(path, []byte(strings.Replace(string(raw), "enabled: false", "enabled: true", 1)), 0600); err != nil {
		t.Fatal(err)
	}
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := l.Addr().String()
	l.Close()
	t.Setenv("FLUXGATE_LISTEN_ADDR", addr)
	t.Setenv("FLUXGATE_BOOTSTRAP_KEY_HASH", auth.HashKey("test-key"))
	t.Setenv("FLUXGATE_LOG_LEVEL", "error")
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- AllInOne(ctx, []string{"-config", path, "-mock-addr", "127.0.0.1:0"}) }()
	defer func() {
		cancel()
		if err := <-done; err != nil {
			t.Error(err)
		}
	}()
	client := &http.Client{Timeout: 2 * time.Second}
	defer client.CloseIdleConnections()
	url := "http://" + addr + "/v1/chat/completions"
	deadline := time.Now().Add(5 * time.Second)
	for {
		resp, err := client.Post(url, "application/json", nil)
		if err == nil {
			resp.Body.Close()
			if resp.StatusCode != 401 {
				t.Fatal(resp.StatusCode)
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatal(err)
		}
		time.Sleep(10 * time.Millisecond)
	}
	for _, want := range []string{"MISS", "HIT"} {
		req, err := http.NewRequestWithContext(ctx, "POST", url, strings.NewReader(`{"model":"mock-gpt","messages":[{"role":"user","content":"hi"}],"temperature":0,"max_tokens":8}`))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Authorization", "Bearer test-key")
		resp, err := client.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		data, err := io.ReadAll(resp.Body)
		resp.Body.Close()
		if err != nil || resp.StatusCode != 200 || resp.Header.Get("X-FluxGate-Cache") != want || !strings.Contains(string(data), "hello") {
			t.Fatal(resp.StatusCode, resp.Header, string(data), err)
		}
	}
}
