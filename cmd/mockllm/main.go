package main

import (
	"context"
	"errors"
	"flag"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/fluxgate/fluxgate/internal/mockllm"
)

func main() {
	addr := flag.String("addr", "127.0.0.1:9090", "mock listener")
	flag.Parse()
	srv := &http.Server{Addr: *addr, Handler: mockllm.New(mockllm.DefaultConfig()), ReadHeaderTimeout: 5 * time.Second}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	exited := make(chan error, 1)
	go func() { exited <- srv.ListenAndServe() }()
	log.Printf("mock listening on %s", *addr)
	select {
	case err := <-exited:
		if !errors.Is(err, http.ErrServerClosed) {
			log.Fatal(err)
		}
	case <-ctx.Done():
		drain, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		if err := srv.Shutdown(drain); err != nil {
			log.Print(err)
			_ = srv.Close()
		}
	}
}
