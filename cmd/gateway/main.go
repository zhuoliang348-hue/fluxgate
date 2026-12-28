package main

import (
	"log"

	"github.com/fluxgate/fluxgate/internal/app"
)

func main() {
	if err := app.Gateway(false); err != nil {
		log.Fatal(err)
	}
}
