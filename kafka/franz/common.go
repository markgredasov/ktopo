package kafkafranz

import (
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/markgredasov/ktopo/kafka"
)

func commonOpts(cfg kafka.Config) []kgo.Opt {
	opts := []kgo.Opt{kgo.SeedBrokers(cfg.Brokers...)}

	return opts
}
