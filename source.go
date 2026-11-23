package ktopo

import (
	"context"
	"fmt"

	"github.com/markgredasov/ktopo/internal/kafka"
	"github.com/markgredasov/ktopo/serde"
)

func passThrough(ctx context.Context, e envelope, emit emitFunc) error { return emit(ctx, e) }

// From читает сообщение из входных топиков
func From[K, V any](t *Topology, ks serde.Serde[K], vs serde.Serde[V], topics ...string) *Stream[K, V] {
	n := t.addNode("source", passThrough)
	spec := &sourceSpec{
		topics: topics,
		node:   n,
		decode: func(r kafka.Record) (envelope, error) {
			k, err := ks.Deserialize(r.Topic, r.Key)
			if err != nil {
				return envelope{}, fmt.Errorf("decode key: %w", err)
			}

			v, err := vs.Deserialize(r.Topic, r.Value)
			if err != nil {
				return envelope{}, fmt.Errorf("decode value: %w", err)
			}

			return envelope{
				key:     k,
				value:   v,
				headers: r.Headers,
				meta:    Meta{Topic: r.Topic, Partition: r.Partition, Offset: r.Offset, Timestamp: r.Timestamp},
			}, nil
		},
	}

	if len(topics) == 0 {
		t.fail(fmt.Errorf("ktopo: From requires at least 1 topic"))
	}

	for _, topic := range topics {
		if _, ok := t.sources[topic]; ok {
			t.fail(fmt.Errorf("ktopo: topic %s is already used as a source", topic))
			continue
		}
		t.sources[topic] = spec
	}

	return &Stream[K, V]{
		t: t,
		n: n,
	}
}
