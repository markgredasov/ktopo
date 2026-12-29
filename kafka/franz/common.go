package kafkafranz

import (
	"log/slog"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/markgredasov/ktopo/kafka"
)

func commonOpts(cfg kafka.Config, logger *slog.Logger) []kgo.Opt {
	opts := []kgo.Opt{
		kgo.SeedBrokers(cfg.Brokers...),
		kgo.WithLogger(slogAdapter{log: logger}),
	}

	return opts
}
