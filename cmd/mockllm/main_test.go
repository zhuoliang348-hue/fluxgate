package main

import (
	"context"

	"os"
	"testing"
)

func TestCommandHelp(t *testing.T) {
	old := os.Args
	defer func() { os.Args = old }()
	os.Args = []string{"mockllm", "-help"}
	main()
}

func TestMockLifecycle(t *testing.T) {
	if err := run(t.Context(), []string{"-addr", "bad"}); err == nil {
		t.Fatal("invalid address accepted")
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := run(ctx, []string{"-addr", "127.0.0.1:0"}); err != nil {
		t.Fatal(err)
	}
}
