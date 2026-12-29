package main

import (
	"context"
	"net"
	"net/http"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/fluxgate/fluxgate/internal/batch"
	"github.com/fluxgate/fluxgate/internal/config"
	"go.uber.org/goleak"
)

func TestM6WorkerWiring(t *testing.T) {
	t.Cleanup(func() { goleak.VerifyNone(t) })
	db := miniredis.RunT(t)
	db.RequireAuth("test-password")
	cfg, err := config.Load("../../configs/gateway.example.yaml")
	if err != nil {
		t.Fatal(err)
	}
	cfg.Redis.Addr = db.Addr()
	cfg.Redis.Timeout = time.Second
	cfg.Auth.Enabled = true
	cfg.Server.MetricsToken = "metrics"
	cfg.Control.AuthToken = "control"
	store := batch.NewMemStore()
	if err := serve(t.Context(), cfg, store, "test", ""); err == nil {
		t.Fatal("missing Redis password accepted")
	}
	cfg.Redis.Password = "test-password"
	if err := serve(t.Context(), cfg, store, "test", "invalid"); err == nil {
		t.Fatal("bad listener")
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	ln.Close()
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- serve(ctx, cfg, store, "test", addr) }()
	defer func() {
		cancel()
		if err := <-done; err != nil {
			t.Error(err)
		}
	}()
	c := &http.Client{Transport: &http.Transport{}, Timeout: time.Second}
	defer c.CloseIdleConnections()
	deadline := time.Now().Add(5 * time.Second)
	for {
		resp, err := c.Get("http://" + addr + "/metrics")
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
		time.Sleep(time.Millisecond * 10)
	}
}
