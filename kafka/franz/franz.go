package kafkafranz

import (
	"fmt"
	"log/slog"
	"slices"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/markgredasov/ktopo/kafka"
)

// NewClients создает и возвращает потребителя и производителя сообщений в Kafka
func NewClients(cfg kafka.Config, groupID string, startOffset kafka.StartOffset, log *slog.Logger) (kafka.Consumer, kafka.Producer, error) {
	if log == nil {
		log = slog.Default()
	}
	commonOpts := commonOpts(cfg, log)

	reset := kgo.NewOffset().AtStart()
	if startOffset == kafka.Latest {
		reset = kgo.NewOffset().AtEnd()
	}

	cons, err := kgo.NewClient(
		append(
			slices.Clone(commonOpts),
			kgo.ConsumerGroup(groupID),
			kgo.DisableAutoCommit(),
			kgo.ConsumeResetOffset(reset),
		)...,
	)
	if err != nil {
		return nil, nil, fmt.Errorf("kafkafranz: create consumer: %w", err)
	}

	prod, err := kgo.NewClient(
		append(
			slices.Clone(commonOpts),
			kgo.ProducerLinger(5*time.Millisecond),
		)...,
	)
	if err != nil {
		cons.Close()
		return nil, nil, fmt.Errorf("kafkafranz: create producer: %w", err)
	}

	log.Info("kafka clients created", "group", groupID, "start_offset", string(startOffset))

	return &consumer{client: cons, log: log}, &producer{client: prod}, nil
}
