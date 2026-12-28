package main

import (
	"os"
	"testing"
)

func TestCommandHelp(t *testing.T) {
	old := os.Args
	defer func() { os.Args = old }()
	os.Args = []string{"gateway", "-help"}
	main()
}
