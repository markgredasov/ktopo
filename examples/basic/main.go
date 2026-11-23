package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"syscall"

	"github.com/markgredasov/ktopo"
	"github.com/markgredasov/ktopo/serde"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	t := ktopo.NewTopology()
	ktopo.From(t, serde.String(), serde.String(), "orders").
		To("big-orders", serde.String(), serde.String())

	app, err := ktopo.New(t, ktopo.WithAppID("orders-app"), ktopo.WithBrokers("localhost:9092"))
	if err != nil {
		log.Fatal(err)
	}

	log.Print("app created")

	if err := app.Run(ctx); err != nil {
		log.Fatal(err)
	}
}
