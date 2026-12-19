package ktopo_test

import (
	"testing"
	"time"

	"github.com/markgredasov/ktopo"
	"github.com/stretchr/testify/assert"

	"github.com/markgredasov/ktopo/kafka"
	"github.com/markgredasov/ktopo/serde"
)

func TestCount_CountsMessagesPerKey(t *testing.T) {
	str := serde.String()
	topo := ktopo.NewTopology()
	ktopo.From(topo, str, str, "in").
		GroupByKey().
		Count().
		To("out", str, serde.JSON[int64]())

	p, _, _ := runRecords(t, topo,
		rec("in", 0, 0, "a", "x"),
		rec("in", 0, 1, "b", "x"),
		rec("in", 0, 2, "a", "x"),
		rec("in", 0, 3, "a", "x"),
		rec("in", 0, 4, "b", "x"),
	)

	assert.Equal(t, keyValues(p), []string{"a=1", "b=1", "a=2", "a=3", "b=2"})
}

func TestCount_StateSurvivesBetweenPolls(t *testing.T) {
	str := serde.String()
	topo := ktopo.NewTopology()
	ktopo.From(topo, str, str, "in").
		GroupByKey().
		Count().
		To("out", str, serde.JSON[int64]())

	c := &fakeConsumer{batches: [][]kafka.Record{
		{rec("in", 0, 0, "a", "x")},
		{rec("in", 0, 1, "a", "x")},
	}}
	p := &fakeProducer{}

	if _, err := runApp(t, topo, c, p); err != nil {
		t.Fatalf("Run: %v", err)
	}

	assert.Equal(t, keyValues(p), []string{"a=1", "a=2"})
}

func TestCount_OutputKeepsTimestampOfTriggeringRecord(t *testing.T) {
	str := serde.String()
	topo := ktopo.NewTopology()
	ktopo.From(topo, str, str, "in").
		GroupByKey().
		Count().
		To("out", str, serde.JSON[int64]())

	t0 := testTime
	p, _, _ := runRecords(t, topo,
		recAt(0, "a", "x", t0),
		recAt(1, "a", "x", t0.Add(time.Second)),
	)

	if len(p.produced) != 2 {
		t.Fatalf("produced %d records, want 2", len(p.produced))
	}
	for i, want := range []time.Time{t0, t0.Add(time.Second)} {
		if got := p.produced[i].Timestamp; !got.Equal(want) {
			t.Errorf("[%d] timestamp = %v, want %v", i, got, want)
		}
	}
}

func TestGroupedStream_EachOperatorHasOwnState(t *testing.T) {
	str := serde.String()
	topo := ktopo.NewTopology()
	grouped := ktopo.From(topo, str, str, "in").GroupByKey()
	grouped.Count().To("first", str, serde.JSON[int64]())
	grouped.Count().To("second", str, serde.JSON[int64]())

	p, _, _ := runRecords(t, topo,
		rec("in", 0, 0, "a", "x"),
		rec("in", 0, 1, "a", "x"),
	)

	want := map[string][]string{
		"first":  {"1", "2"},
		"second": {"1", "2"},
	}
	got := producedByTopic(p)
	for topic, w := range want {
		assert.Equal(t, got[topic], w)
	}
}
