package kafkafranz

import (
	"fmt"
	"log"
	"os"
	"slices"
	"time"

	"github.com/markgredasov/ktopo/internal/kafka"
	"github.com/twmb/franz-go/pkg/kgo"
)

var ErrNotImplemented = fmt.Errorf("not implemented yet")

// NewClients создает и возвращает потребителя и производителя сообщений в Kafka
func NewClients(cfg kafka.Config, groupID string, startOffset kafka.StartOffset) (kafka.Consumer, kafka.Producer, error) {
	commonOpts, err := commonOpts(cfg)
	if err != nil {
		return nil, nil, err
	}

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
			kgo.WithLogger(kgo.BasicLogger(os.Stderr, kgo.LogLevelDebug, nil)),
		)...,
	)
	if err != nil {
		return nil, nil, fmt.Errorf("kafkafranz: create consumer: %w", err)
	}

	prod, err := kgo.NewClient(
		append(
			slices.Clone(commonOpts),
			kgo.ProducerLinger(5*time.Millisecond),
			kgo.WithLogger(kgo.BasicLogger(os.Stderr, kgo.LogLevelDebug, nil)),
		)...,
	)
	if err != nil {
		cons.Close()
		return nil, nil, fmt.Errorf("kafkafranz: create producer: %w", err)
	}

	log.Println("consumer and producer created")

	return &consumer{client: cons}, &producer{client: prod}, nil
}
