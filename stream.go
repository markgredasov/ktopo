package ktopo

import (
	"context"
	"slices"

	"github.com/markgredasov/ktopo/kafka"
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

// Map поэлементно преобразует сообщения
func (s *Stream[K, V]) Map[K2, V2 any](f func(K, V) (K2, V2)) *Stream[K2, V2] {
	n := s.t.addNode("map", func(ctx context.Context, e envelope, emit emitFunc) error {
		k, v := unwrap[K, V](e)
		e.key, e.value = f(k, v)
		return emit(ctx, e)
	}, s.n)
	return &Stream[K2, V2]{t: s.t, n: n}
}

// Filter пропускает только сообщения, удовлетворяющие заданной функции-предикату
func (s *Stream[K, V]) Filter(pred func(K, V) bool) *Stream[K, V] {
	n := s.t.addNode("filter", func(ctx context.Context, e envelope, emit emitFunc) error {
		k, v := unwrap[K, V](e)
		if !pred(k, v) {
			return nil
		}
		return emit(ctx, e)
	}, s.n)
	return &Stream[K, V]{t: s.t, n: n}
}

// FlatMap преобразует одно сообщение в 0, 1 или несколько сообщений
func (s *Stream[K, V]) FlatMap[K2, V2 any](f func(K, V) []KV[K2, V2]) *Stream[K2, V2] {
	n := s.t.addNode("flatMap", func(ctx context.Context, e envelope, emit emitFunc) error {
		k, v := unwrap[K, V](e)
		for _, out := range f(k, v) {
			e.key, e.value = out.Key, out.Value
			if err := emit(ctx, e); err != nil {
				return err
			}
		}
		return nil
	}, s.n)
	return &Stream[K2, V2]{t: s.t, n: n}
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
				Headers:   slices.Concat(e.headers, cfg.headers),
			}, nil
		},
	}
}
