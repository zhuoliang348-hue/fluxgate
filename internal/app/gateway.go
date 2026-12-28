// Package app wires the gateway command and its self-contained local demo.
package app

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/fluxgate/fluxgate/internal/config"
	"github.com/fluxgate/fluxgate/internal/mockllm"
	"github.com/fluxgate/fluxgate/internal/observability"
	"github.com/fluxgate/fluxgate/internal/proxy"
)

func Gateway(demo bool) error {
	path := flag.String("config", "configs/gateway.example.yaml", "gateway YAML file")
	var mockAddr string
	if demo {
		flag.StringVar(&mockAddr, "mock-addr", "127.0.0.1:9090", "embedded mock listener")
	}
	flag.Parse()
	cfg, err := config.Load(*path)
	if err != nil {
		return err
	}
	log := observability.NewLogger(os.Stdout, cfg.Logging)
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	exited := make(chan error, 2)
	if demo {
		ln, err := net.Listen("tcp", mockAddr)
		if err != nil {
			return err
		}
		mock := mockllm.DefaultConfig()
		u := &cfg.Upstreams[0]
		u.BaseURL = "http://" + ln.Addr().String() + "/v1"
		u.APIKey = ""
		u.Models = mock.Models
		cfg.Upstreams = cfg.Upstreams[:1]
		srv := &http.Server{Handler: mockllm.New(mock), ReadHeaderTimeout: 5 * time.Second}
		defer srv.Close() // keep the upstream alive throughout the gateway drain
		go func() { exited <- srv.Serve(ln) }()
		log.Info("mock listening", "addr", ln.Addr().String())
	}
	gateway, err := proxy.NewServer(cfg, log)
	if err != nil {
		return err
	}
	ln, err := net.Listen("tcp", cfg.Server.ListenAddr)
	if err != nil {
		return err
	}
	go func() { exited <- gateway.Serve(ln) }()
	log.Info("gateway listening", "addr", ln.Addr().String())
	if demo {
		fmt.Printf("curl -N http://%s/v1/chat/completions -H 'Content-Type: application/json' -d '%s'\n", ln.Addr(), `{"model":"mock-gpt","messages":[{"role":"user","content":"hello"}],"stream":true}`)
	}
	select {
	case <-ctx.Done():
		log.Info("draining gateway", "timeout", cfg.Server.ShutdownDrainTimeout)
	case err = <-exited:
	}
	return errors.Join(err, gateway.Shutdown(context.Background()))
}
