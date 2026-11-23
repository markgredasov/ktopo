package kafkafranz

import (
	"github.com/markgredasov/ktopo/internal/kafka"
	"github.com/twmb/franz-go/pkg/kgo"
)

func commonOpts(cfg kafka.Config) ([]kgo.Opt, error) {
	opts := []kgo.Opt{kgo.SeedBrokers(cfg.Brokers...)}

	return opts, nil
}
