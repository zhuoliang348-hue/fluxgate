package main

import (
	"context"
	"errors"
	"flag"
	"log"
	"net"
	"net/http"
	"os"
	"time"

	"github.com/fluxgate/fluxgate/internal/app"
	"github.com/fluxgate/fluxgate/internal/mockllm"
)

func main() { app.Main(run) }

func run(ctx context.Context, args []string) error {
	flags := flag.NewFlagSet(os.Args[0], flag.ContinueOnError)
	addr := flags.String("addr", "127.0.0.1:9090", "mock listener")
	if err := app.ParseFlags(flags, args); err != nil {
		return err
	}
	ln, err := net.Listen("tcp", *addr)
	if err != nil {
		return err
	}
	srv := &http.Server{Handler: mockllm.New(mockllm.DefaultConfig()), ReadHeaderTimeout: 5 * time.Second}
	defer srv.Close()
	exited := make(chan error, 1)
	go func() { exited <- srv.Serve(ln) }()
	log.Printf("mock listening on %s", ln.Addr())
	select {
	case err = <-exited:
	case <-ctx.Done():
		drain, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		err = srv.Shutdown(drain)
	}
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}
