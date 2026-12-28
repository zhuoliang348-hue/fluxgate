package app

import (
	"context"
	"errors"
	"flag"
	"io"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"
)

const example = "../../configs/gateway.example.yaml"

func TestCommands(t *testing.T) {
	Main(func(ctx context.Context, args []string) error { return flag.ErrHelp })
	if err := Gateway(t.Context(), []string{"-help"}); !errors.Is(err, flag.ErrHelp) {
		t.Fatal(err)
	}
	if err := Gateway(t.Context(), []string{"-unknown-flag"}); !errors.Is(err, errUsage) {
		t.Fatal(err)
	}
	if err := Gateway(t.Context(), []string{"-config", "missing.yaml"}); err == nil {
		t.Fatal("missing config accepted")
	}
	t.Setenv("FLUXGATE_LOG_LEVEL", "error")
	occupied, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer occupied.Close()
	t.Setenv("FLUXGATE_LISTEN_ADDR", occupied.Addr().String())
	if err := Gateway(t.Context(), []string{"-config", example}); err == nil {
		t.Fatal("gateway ignored bind error")
	}
	if err := AllInOne(t.Context(), []string{"-config", example, "-mock-addr", occupied.Addr().String()}); err == nil {
		t.Fatal("mock ignored bind error")
	}
}

func TestAllInOne(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	_ = ln.Close()
	t.Setenv("FLUXGATE_LISTEN_ADDR", addr)
	t.Setenv("FLUXGATE_LOG_LEVEL", "error")
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() {
		defer close(done)
		if err := AllInOne(ctx, []string{"-config", example, "-mock-addr", "127.0.0.1:0"}); err != nil {
			t.Error(err)
		}
	}()
	defer func() { cancel(); <-done }()
	client := &http.Client{Timeout: 3 * time.Second}
	defer client.CloseIdleConnections()
	deadline := time.Now().Add(5 * time.Second)
	for {
		resp, err := client.Post("http://"+addr+"/v1/chat/completions", "application/json", strings.NewReader(`{"model":"mock-gpt","messages":[{"role":"user","content":"ping"}]}`))
		if err == nil {
			data, err := io.ReadAll(resp.Body)
			_ = resp.Body.Close()
			if err != nil || resp.StatusCode != 200 || !strings.Contains(string(data), "hello") {
				t.Fatal(resp.StatusCode, string(data), err)
			}
			return
		}
		if time.Now().After(deadline) {
			t.Fatal(err)
		}
		select {
		case <-done:
			t.Fatal("allinone exited early")
		case <-time.After(10 * time.Millisecond):
		}
	}
}
