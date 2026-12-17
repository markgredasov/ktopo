package ktopo_test

import (
	"errors"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/markgredasov/ktopo"

	"github.com/markgredasov/ktopo/kafka"
	"github.com/markgredasov/ktopo/serde"
)

func TestTo_SerializersReceiveOutputTopic(t *testing.T) {
	kr, vr := &topicRecorder{}, &topicRecorder{}

	topo := ktopo.NewTopology()
	ktopo.From(topo, serde.String(), serde.String(), "in").
		To("out", kr.codec(), vr.codec())

	p, _, _ := runRecords(t, topo, rec("in", 0, 0, "k", "v"))

	if len(p.produced) != 1 {
		t.Fatalf("produced %d records, want 1", len(p.produced))
	}
	if r := p.produced[0]; string(r.Key) != "k" || string(r.Value) != "v" {
		t.Errorf("key/value = %q/%q, want k/v", r.Key, r.Value)
	}

	want := []string{"out"}
	if !slices.Equal(kr.serialized, want) {
		t.Errorf("key serializer topics = %v, want %v", kr.serialized, want)
	}
	if !slices.Equal(vr.serialized, want) {
		t.Errorf("value serializer topics = %v, want %v", vr.serialized, want)
	}
}

func TestTo_SerializeErrorSkipsRecord(t *testing.T) {
	boom := errors.New("boom")

	tests := []struct {
		name  string
		first kvPair
	}{
		{"key", kvPair{key: "bad", value: "v"}},
		{"value", kvPair{key: "k", value: "bad"}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			topo := ktopo.NewTopology()
			ktopo.From(topo, serde.String(), serde.String(), "in").
				To("out", failEncodeOn("bad", boom), failEncodeOn("bad", boom))

			p, c, logs := runRecords(t, topo,
				rec("in", 0, 0, tt.first.key, tt.first.value),
				rec("in", 0, 1, "k", "ok"),
			)

			if got, want := values(p.produced), []string{"ok"}; !slices.Equal(got, want) {
				t.Errorf("produced = %v, want %v", got, want)
			}
			for _, s := range []string{"operator=sink-2", "boom", "offset=0"} {
				if !strings.Contains(logs, s) {
					t.Errorf("logs do not contain %q:\n%s", s, logs)
				}
			}
			if got := c.committed()[kafka.TopicPartition{Topic: "in", Partition: 0}]; got != 2 {
				t.Errorf("committed offset = %d, want 2", got)
			}
		})
	}
}

type kvPair struct{ key, value string }

func TestTo_WritesChangedTypes(t *testing.T) {
	topo := ktopo.NewTopology()
	ktopo.From(topo, serde.String(), serde.String(), "in").
		Map(func(k, v string) (string, order) { return k, order{ID: len(v)} }).
		To("out", serde.String(), serde.JSON[order]())

	p, _, _ := runRecords(t, topo, rec("in", 0, 0, "k", "1234567"))

	if len(p.produced) != 1 {
		t.Fatalf("produced %d records, want 1", len(p.produced))
	}
	r := p.produced[0]
	if string(r.Key) != "k" {
		t.Errorf("key = %q, want k", r.Key)
	}
	if string(r.Value) != `{"id":7}` {
		t.Errorf("value = %q, want {\"id\":7}", r.Value)
	}
}

func TestTo_Headers(t *testing.T) {
	str := serde.String()

	t.Run("none by default", func(t *testing.T) {
		topo := ktopo.NewTopology()
		ktopo.From(topo, str, str, "in").To("out", str, str)

		p, _, _ := runRecords(t, topo, rec("in", 0, 0, "k", "v"))

		if len(p.produced) != 1 || len(p.produced[0].Headers) != 0 {
			t.Errorf("produced = %+v, want one record without headers", p.produced)
		}
	})

	t.Run("several options keep order", func(t *testing.T) {
		topo := ktopo.NewTopology()
		ktopo.From(topo, str, str, "in").
			To("out", str, str,
				ktopo.WithHeader("a", []byte("1")),
				ktopo.WithHeader("b", []byte("2")),
			)

		p, _, _ := runRecords(t, topo, rec("in", 0, 0, "k", "v"))

		want := []kafka.Header{
			{Key: "a", Value: []byte("1")},
			{Key: "b", Value: []byte("2")},
		}
		if len(p.produced) != 1 || !reflect.DeepEqual(p.produced[0].Headers, want) {
			t.Errorf("produced = %+v, want headers %+v", p.produced, want)
		}
	})

	t.Run("not shared between sinks", func(t *testing.T) {
		topo := ktopo.NewTopology()
		s := ktopo.From(topo, str, str, "in")
		s.To("with", str, str, ktopo.WithHeader("x", []byte("1")))
		s.To("without", str, str)

		p, _, _ := runRecords(t, topo, rec("in", 0, 0, "k", "v"))

		if len(p.produced) != 2 {
			t.Fatalf("produced %d records, want 2", len(p.produced))
		}
		for _, r := range p.produced {
			switch r.Topic {
			case "with":
				if len(r.Headers) != 1 {
					t.Errorf("topic with: headers = %+v, want 1", r.Headers)
				}
			case "without":
				if len(r.Headers) != 0 {
					t.Errorf("topic without: headers = %+v, want none", r.Headers)
				}
			default:
				t.Errorf("unexpected topic %q", r.Topic)
			}
		}
	})
}

func TestTo_ForwardsSourceHeaders(t *testing.T) {
	str := serde.String()
	topo := ktopo.NewTopology()
	ktopo.From(topo, str, str, "in").
		To("out", str, str, ktopo.WithHeader("source", []byte("ktopo")))

	in := rec("in", 0, 0, "k", "v")
	in.Headers = []kafka.Header{{Key: "trace", Value: []byte("42")}}

	p, _, _ := runRecords(t, topo, in)

	want := []kafka.Header{
		{Key: "trace", Value: []byte("42")},
		{Key: "source", Value: []byte("ktopo")},
	}
	if len(p.produced) != 1 || !reflect.DeepEqual(p.produced[0].Headers, want) {
		t.Errorf("produced = %+v, want headers %+v", p.produced, want)
	}
}
