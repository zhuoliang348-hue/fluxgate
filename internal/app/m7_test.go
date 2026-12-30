package app

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"

	"go.uber.org/goleak"
)

func startAdminDemo(t *testing.T, args ...string) func(method, route string) string {
	t.Helper()
	t.Cleanup(func() { goleak.VerifyNone(t) })
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	ln.Close()
	t.Setenv("FLUXGATE_LISTEN_ADDR", addr)
	t.Setenv("FLUXGATE_LOG_LEVEL", "error")
	t.Setenv("FLUXGATE_BOOTSTRAP_KEY_HASH", "")
	token := rand.Text()
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() {
		done <- AllInOne(ctx, append(args, "-admin-token", token))
	}()
	t.Cleanup(func() {
		cancel()
		if err := <-done; err != nil {
			t.Error(err)
		}
	})
	client := &http.Client{Timeout: 2 * time.Second}
	t.Cleanup(client.CloseIdleConnections)
	return func(method, route string) string {
		t.Helper()
		req, _ := http.NewRequest(method, "http://"+addr+"/admin/"+route, nil)
		req.Header.Set("Authorization", "Bearer "+token)
		for deadline := time.Now().Add(5 * time.Second); ; {
			res, err := client.Do(req)
			if err != nil {
				if time.Now().After(deadline) {
					t.Fatal(err)
				}
				time.Sleep(10 * time.Millisecond)
				continue
			}
			defer res.Body.Close()
			data, err := io.ReadAll(res.Body)
			if err != nil || res.StatusCode != 200 || strings.Contains(string(data), token) {
				t.Fatal(route, res.StatusCode, err)
			}
			return string(data)
		}
	}
}

func TestM7AdminDemo(t *testing.T) {
	request := startAdminDemo(t, "-config", example, "-mock-addr", "127.0.0.1:0")
	get := func(route string) string { return request("GET", route) }
	if !strings.Contains(get(""), "FluxGate") || !strings.Contains(get("app.js"), "sessionStorage") || !strings.Contains(get("app.css"), "dialog") {
		t.Fatal("embedded assets unavailable")
	}
	var data struct {
		Tenants []struct {
			ID      string `json:"tenant_id"`
			Balance int64  `json:"balance_micros"`
		} `json:"tenants"`
	}
	if err := json.Unmarshal([]byte(get("v1/tenants")), &data); err != nil || len(data.Tenants) != 1 || data.Tenants[0].ID != "demo" || data.Tenants[0].Balance != 10000000 {
		t.Fatal(data, err)
	}
	if !strings.Contains(get("v1/upstreams"), "mock-gpt") {
		t.Fatal("missing demo model")
	}
}
