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

type order struct {
	ID int `json:"id"`
}

func TestPipeline_FilterMapFlatMapTo(t *testing.T) {
	topo := ktopo.NewTopology()
	ktopo.From(topo, serde.String(), serde.String(), "in").
		Filter(func(_, v string) bool { return v != "skip" }).
		Map(func(k, v string) (string, string) { return k, strings.ToUpper(v) }).
		FlatMap(func(k, v string) []ktopo.KV[string, string] {
			return []ktopo.KV[string, string]{
				{Key: k, Value: v + "-1"},
				{Key: k, Value: v + "-2"},
			}
		}).
		To("out", serde.String(), serde.String())

	c := &fakeConsumer{batches: [][]kafka.Record{{
		rec("in", 0, 0, "key", "a"),
		rec("in", 0, 1, "key", "skip"),
		rec("in", 0, 2, "key", "b"),
	}}}
	p := &fakeProducer{}

	if _, err := runApp(t, topo, c, p); err != nil {
		t.Fatalf("Run: %v", err)
	}

	got := values(p.produced)
	want := []string{"A-1", "A-2", "B-1", "B-2"}
	if !slices.Equal(got, want) {
		t.Errorf("produced = %v, want %v", got, want)
	}
	if !slices.Equal(c.subscribed, []string{"in"}) {
		t.Errorf("subscribed = %v, want [in]", c.subscribed)
	}
}

func TestPipeline_FanOut(t *testing.T) {
	topo := ktopo.NewTopology()
	s := ktopo.From(topo, serde.String(), serde.String(), "in")
	s.Map(func(k, v string) (string, string) { return k, strings.ToUpper(v) }).
		To("upper", serde.String(), serde.String())
	s.Filter(func(_, v string) bool { return len(v) > 3 }).
		To("long", serde.String(), serde.String())

	c := &fakeConsumer{batches: [][]kafka.Record{{
		rec("in", 0, 0, "k", "ab"),
		rec("in", 0, 1, "k", "abcd"),
	}}}
	p := &fakeProducer{}

	if _, err := runApp(t, topo, c, p); err != nil {
		t.Fatalf("Run: %v", err)
	}

	byTopic := map[string][]string{}
	for _, r := range p.produced {
		byTopic[r.Topic] = append(byTopic[r.Topic], string(r.Value))
	}
	want := map[string][]string{
		"upper": {"AB", "ABCD"},
		"long":  {"abcd"},
	}
	if !reflect.DeepEqual(byTopic, want) {
		t.Errorf("produced by topic = %v, want %v", byTopic, want)
	}
}

func TestPipeline_MultipleSourceTopicsSubscribedSorted(t *testing.T) {
	topo := ktopo.NewTopology()
	ktopo.From(topo, serde.String(), serde.String(), "zeta", "alpha").
		To("out", serde.String(), serde.String())

	c := &fakeConsumer{}
	if _, err := runApp(t, topo, c, &fakeProducer{}); err != nil {
		t.Fatalf("Run: %v", err)
	}
	if want := []string{"alpha", "zeta"}; !slices.Equal(c.subscribed, want) {
		t.Errorf("subscribed = %v, want %v", c.subscribed, want)
	}
}

func TestSink_HeadersTimestampPartition(t *testing.T) {
	topo := ktopo.NewTopology()
	ktopo.From(topo, serde.String(), serde.String(), "in").
		To("out", serde.String(), serde.String(), ktopo.WithHeader("source", []byte("ktopo")))

	c := &fakeConsumer{batches: [][]kafka.Record{{
		rec("in", 0, 0, "k", "a"),
		rec("in", 0, 1, "k", "b"),
	}}}
	p := &fakeProducer{}

	if _, err := runApp(t, topo, c, p); err != nil {
		t.Fatalf("Run: %v", err)
	}
	if len(p.produced) != 2 {
		t.Fatalf("produced %d records, want 2", len(p.produced))
	}

	for i, r := range p.produced {
		if r.Topic != "out" {
			t.Errorf("[%d] topic = %q, want out", i, r.Topic)
		}
		if r.Partition != kafka.AnyPartition {
			t.Errorf("[%d] partition = %d, want AnyPartition", i, r.Partition)
		}
		if !r.Timestamp.Equal(testTime) {
			t.Errorf("[%d] timestamp = %v, want %v", i, r.Timestamp, testTime)
		}
		if len(r.Headers) != 1 || r.Headers[0].Key != "source" || string(r.Headers[0].Value) != "ktopo" {
			t.Errorf("[%d] headers = %+v", i, r.Headers)
		}
	}

	p.produced[0].Headers[0].Key = "mutated"
	if p.produced[1].Headers[0].Key != "source" {
		t.Error("headers are shared between records")
	}
}

func TestPipeline_CommitsOffsetPlusOnePerPartition(t *testing.T) {
	topo := ktopo.NewTopology()
	ktopo.From(topo, serde.String(), serde.String(), "in").
		To("out", serde.String(), serde.String())

	c := &fakeConsumer{batches: [][]kafka.Record{{
		rec("in", 0, 5, "k", "a"),
		rec("in", 0, 6, "k", "b"),
		rec("in", 1, 10, "k", "c"),
	}}}

	if _, err := runApp(t, topo, c, &fakeProducer{}); err != nil {
		t.Fatalf("Run: %v", err)
	}

	want := map[kafka.TopicPartition]int64{
		{Topic: "in", Partition: 0}: 7,
		{Topic: "in", Partition: 1}: 11,
	}
	if got := c.committed(); !reflect.DeepEqual(got, want) {
		t.Errorf("committed = %v, want %v", got, want)
	}
}

func TestPipeline_FlushHappensBeforeCommit(t *testing.T) {
	topo := ktopo.NewTopology()
	ktopo.From(topo, serde.String(), serde.String(), "in").
		To("out", serde.String(), serde.String())

	el := &eventLog{}
	c := &fakeConsumer{log: el, batches: [][]kafka.Record{{rec("in", 0, 0, "k", "a")}}}
	p := &fakeProducer{log: el}

	if _, err := runApp(t, topo, c, p); err != nil {
		t.Fatalf("Run: %v", err)
	}

	if len(el.events) < 2 || el.events[0] != "flush" || el.events[1] != "commit" {
		t.Errorf("events = %v, want flush before commit", el.events)
	}
}

func TestPipeline_DecodeErrorIsLoggedAndRecordSkipped(t *testing.T) {
	topo := ktopo.NewTopology()
	ktopo.From(topo, serde.String(), serde.JSON[order](), "in").
		To("out", serde.String(), serde.JSON[order]())

	c := &fakeConsumer{batches: [][]kafka.Record{{
		rec("in", 0, 0, "k", "{not json"),
		rec("in", 0, 1, "k", `{"id":2}`),
	}}}
	p := &fakeProducer{}

	logs, err := runApp(t, topo, c, p)
	if err != nil {
		t.Fatalf("Run: %v", err)
	}

	if got, want := values(p.produced), []string{`{"id":2}`}; !slices.Equal(got, want) {
		t.Errorf("produced = %v, want %v", got, want)
	}
	for _, s := range []string{"record processing failed", "operator=source-1", "decode value"} {
		if !strings.Contains(logs, s) {
			t.Errorf("logs do not contain %q:\n%s", s, logs)
		}
	}
	if got := c.committed()[kafka.TopicPartition{Topic: "in", Partition: 0}]; got != 2 {
		t.Errorf("committed offset = %d, want 2 (битое сообщение не должно блокировать партицию)", got)
	}
}

func TestPipeline_PanicInOperatorIsRecovered(t *testing.T) {
	topo := ktopo.NewTopology()
	ktopo.From(topo, serde.String(), serde.String(), "in").
		Map(func(k, v string) (string, string) {
			if v == "panic" {
				panic("panic")
			}
			return k, v
		}).
		To("out", serde.String(), serde.String())

	c := &fakeConsumer{batches: [][]kafka.Record{{
		rec("in", 0, 0, "k", "panic"),
		rec("in", 0, 1, "k", "ok"),
	}}}
	p := &fakeProducer{}

	logs, err := runApp(t, topo, c, p)
	if err != nil {
		t.Fatalf("Run: %v", err)
	}

	if got, want := values(p.produced), []string{"ok"}; !slices.Equal(got, want) {
		t.Errorf("produced = %v, want %v", got, want)
	}
	if !strings.Contains(logs, "operator=map-2") || !strings.Contains(logs, "panic") {
		t.Errorf("unexpected logs:\n%s", logs)
	}
}

func TestPipeline_ProduceErrorStopsRunWithoutCommit(t *testing.T) {
	topo := ktopo.NewTopology()
	ktopo.From(topo, serde.String(), serde.String(), "in").
		To("out", serde.String(), serde.String())

	boom := errors.New("broker down")
	c := &fakeConsumer{batches: [][]kafka.Record{{rec("in", 0, 0, "k", "a")}}}
	p := &fakeProducer{produceErr: boom}

	_, err := runApp(t, topo, c, p)

	if !errors.Is(err, boom) {
		t.Fatalf("err = %v, want it to wrap %v", err, boom)
	}
	if len(c.commits) != 0 {
		t.Errorf("commits = %v, want none", c.commits)
	}
	if !c.closed || !p.closed {
		t.Errorf("clients not closed: consumer=%v producer=%v", c.closed, p.closed)
	}
}

func TestRun_FlushErrorIsNotFollowedByCommitOnShutdown(t *testing.T) {
	topo := ktopo.NewTopology()
	ktopo.From(topo, serde.String(), serde.String(), "in").
		To("out", serde.String(), serde.String())

	boom := errors.New("delivery failed")
	c := &fakeConsumer{batches: [][]kafka.Record{{rec("in", 0, 0, "k", "a")}}}
	p := &fakeProducer{flushErrOnce: boom}

	_, err := runApp(t, topo, c, p)

	if !errors.Is(err, boom) {
		t.Fatalf("err = %v, want it to wrap %v", err, boom)
	}
	if len(c.commits) != 0 {
		t.Errorf("commits = %v, want none", c.commits)
	}
}

func TestPipeline_RecordFromUnknownTopicIsIgnored(t *testing.T) {
	topo := ktopo.NewTopology()
	ktopo.From(topo, serde.String(), serde.String(), "in").
		To("out", serde.String(), serde.String())

	c := &fakeConsumer{batches: [][]kafka.Record{{rec("other", 0, 0, "k", "a")}}}
	p := &fakeProducer{}

	if _, err := runApp(t, topo, c, p); err != nil {
		t.Fatalf("Run: %v", err)
	}
	if len(p.produced) != 0 {
		t.Errorf("produced = %v, want nothing", values(p.produced))
	}
}

func TestRun_FatalErrorsAreReturnedAndClientsClosed(t *testing.T) {
	boom := errors.New("boom")

	tests := []struct {
		name     string
		consumer *fakeConsumer
		producer *fakeProducer
		wantText string
	}{
		{
			name:     "subscribe",
			consumer: &fakeConsumer{subscribeErr: boom},
			producer: &fakeProducer{},
			wantText: "subscribe",
		},
		{
			name:     "poll",
			consumer: &fakeConsumer{pollErr: boom},
			producer: &fakeProducer{},
			wantText: "poll",
		},
		{
			name: "commit",
			consumer: &fakeConsumer{
				commitErr: boom,
				batches:   [][]kafka.Record{{rec("in", 0, 0, "k", "a")}},
			},
			producer: &fakeProducer{},
			wantText: "commit",
		},
		{
			name: "flush",
			consumer: &fakeConsumer{
				batches: [][]kafka.Record{{rec("in", 0, 0, "k", "a")}},
			},
			producer: &fakeProducer{flushErr: boom},
			wantText: "flush",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			topo := ktopo.NewTopology()
			ktopo.From(topo, serde.String(), serde.String(), "in").
				To("out", serde.String(), serde.String())

			_, err := runApp(t, topo, tt.consumer, tt.producer)

			if !errors.Is(err, boom) {
				t.Fatalf("err = %v, want it to wrap %v", err, boom)
			}
			if !strings.Contains(err.Error(), tt.wantText) {
				t.Errorf("err = %q, want it to mention %q", err, tt.wantText)
			}
			if !tt.consumer.closed || !tt.producer.closed {
				t.Errorf("clients not closed: consumer=%v producer=%v",
					tt.consumer.closed, tt.producer.closed)
			}
		})
	}
}

func TestRun_GracefulShutdownClosesClientsAndReturnsNil(t *testing.T) {
	topo := ktopo.NewTopology()
	ktopo.From(topo, serde.String(), serde.String(), "in").
		To("out", serde.String(), serde.String())

	c := &fakeConsumer{}
	p := &fakeProducer{}

	if _, err := runApp(t, topo, c, p); err != nil {
		t.Fatalf("Run: %v", err)
	}
	if !c.closed || !p.closed {
		t.Errorf("clients not closed: consumer=%v producer=%v", c.closed, p.closed)
	}
}
