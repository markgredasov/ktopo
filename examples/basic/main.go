package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"github.com/markgredasov/ktopo"

	"github.com/markgredasov/ktopo/serde"
)

func mapFunc(s1, s2 string) (string, string) {
	return fmt.Sprintf("%s mapped", s1), fmt.Sprintf("%s mapped", s2)
}

func filterFunc(_, s2 string) bool {
	return strings.Contains(s2, "filter")
}

func flatMapFunc(s1, s2 string) []ktopo.KV[string, string] {
	return []ktopo.KV[string, string]{
		{
			Key:   s1,
			Value: fmt.Sprintf("[1] %s", s2),
		},
		{
			Key:   s1,
			Value: fmt.Sprintf("[2] %s", s2),
		},
	}
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	t := ktopo.NewTopology()
	ktopo.From(t, serde.String(), serde.String(), "in").
		Map(mapFunc).
		Filter(filterFunc).
		FlatMap(flatMapFunc).
		To("out", serde.String(), serde.String())

	app, err := ktopo.New(t, ktopo.WithAppID("inout"), ktopo.WithBrokers("localhost:9092"))
	if err != nil {
		log.Println(err)
		return
	}

	if err := app.Run(ctx); err != nil {
		log.Println(err)
		return
	}
}
