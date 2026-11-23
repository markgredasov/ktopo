package ktopo

import (
	"slices"

	"github.com/markgredasov/ktopo/internal/kafka"
	"github.com/markgredasov/ktopo/serde"
)

type Stream[K, V any] struct {
	t *Topology
	n *node
}

type SinkOption func(*sinkConfig)

type sinkConfig struct {
	headers []kafka.Header
}

// WithHeader добавляет заголовки ко всем записываемым сообщениям
func WithHeader(key string, value []byte) SinkOption {
	return func(c *sinkConfig) { c.headers = append(c.headers, kafka.Header{Key: key, Value: value}) }
}

// To записывает сообщения в выходной топик, завершая цепочку
func (s *Stream[K, V]) To(topic string, ks serde.Serde[K], vs serde.Serde[V], opts ...SinkOption) {
	var cfg sinkConfig
	for _, o := range opts {
		o(&cfg)
	}

	n := s.t.addNode("sink", nil, s.n)
	n.sink = &sinkSpec{
		topic: topic,
		encode: func(e envelope) (kafka.ProducerRecord, error) {
			k, v := unwrap[K, V](e)
			kb, err := ks.Serialize(topic, k)
			if err != nil {
				return kafka.ProducerRecord{}, err
			}
			vb, err := vs.Serialize(topic, v)
			if err != nil {
				return kafka.ProducerRecord{}, err
			}

			return kafka.ProducerRecord{
				Topic:     topic,
				Partition: kafka.AnyPartition,
				Timestamp: e.meta.Timestamp,
				Key:       kb,
				Value:     vb,
				Headers:   slices.Clone(cfg.headers),
			}, nil
		},
	}
}
