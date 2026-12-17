package ktopo_test

import (
	"testing"

	"github.com/markgredasov/ktopo"

	"github.com/markgredasov/ktopo/kafka"
	"github.com/markgredasov/ktopo/serde"
)

// topicRecorder - serde[string], запоминающий топики, с которыми его вызывали.
type topicRecorder struct {
	serialized   []string
	deserialized []string
}

func (r *topicRecorder) codec() serde.Serde[string] {
	return serde.New(
		func(topic, s string) ([]byte, error) {
			r.serialized = append(r.serialized, topic)
			return []byte(s), nil
		},
		func(topic string, b []byte) (string, error) {
			r.deserialized = append(r.deserialized, topic)
			return string(b), nil
		},
	)
}

// failDecodeOn - serde, у которого Deserialize падает на данных, равных bad.
func failDecodeOn(bad string, err error) serde.Serde[string] {
	return serde.New(
		func(_, s string) ([]byte, error) { return []byte(s), nil },
		func(_ string, b []byte) (string, error) {
			if string(b) == bad {
				return "", err
			}
			return string(b), nil
		},
	)
}

// failEncodeOn - serde, у которого Serialize падает на значении bad.
func failEncodeOn(bad string, err error) serde.Serde[string] {
	return serde.New(
		func(_, s string) ([]byte, error) {
			if s == bad {
				return nil, err
			}
			return []byte(s), nil
		},
		func(_ string, b []byte) (string, error) { return string(b), nil },
	)
}

// runRecords запускает топологию на одной пачке сообщений и падает, если Run вернул ошибку.
func runRecords(t *testing.T, topo *ktopo.Topology, records ...kafka.Record) (*fakeProducer, *fakeConsumer, string) {
	t.Helper()

	c := &fakeConsumer{batches: [][]kafka.Record{records}}
	p := &fakeProducer{}

	logs, err := runApp(t, topo, c, p)
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	return p, c, logs
}
