package main

import (
	"errors"
	"flag"
	"testing"
)

func TestWorkerFlags(t *testing.T) {
	t.Setenv("FLUXGATE_PG_DSN", "")
	if err := run(t.Context(), []string{"-help"}); !errors.Is(err, flag.ErrHelp) {
		t.Fatal(err)
	}
	for _, flags := range [][]string{
		{"-unknown"}, {"-config", "missing.yaml"},
		{"-config", "../../configs/gateway.example.yaml"},
		{"-config", "../../configs/gateway.example.yaml", "-redis-addr", "localhost:6379", "-pg-dsn", "bad", "-concurrency", "0"},
		{"-config", "../../configs/gateway.example.yaml", "-redis-addr", "localhost:6379", "-pg-dsn", "bad", "-control-addr", ""},
		{"-config", "../../configs/gateway.example.yaml", "-redis-addr", "localhost:6379", "-pg-dsn", "bad", "-control-addr", "localhost:9092", "-concurrency", "1", "-lease-ttl", "5s", "-promote-interval", "10ms", "-reclaim-interval", "1s", "-backoff-base", "10ms", "-backoff-max", "1s", "-shutdown-timeout", "5s"},
	} {
		if err := run(t.Context(), flags); err == nil {
			t.Fatal(flags)
		}
	}
}
