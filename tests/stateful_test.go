package ktopo_test

import (
	"strings"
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

func TestReduce_FoldsValuesPerKey(t *testing.T) {
	str := serde.String()
	topo := ktopo.NewTopology()

	calls := 0
	ktopo.From(topo, str, str, "in").
		GroupByKey().
		Reduce(func(acc, v string) string {
			calls++
			return acc + "+" + v
		}).
		To("out", str, str)

	p, _, _ := runRecords(t, topo,
		rec("in", 0, 0, "a", "1"),
		rec("in", 0, 1, "b", "2"),
		rec("in", 0, 2, "a", "3"),
		rec("in", 0, 3, "a", "4"),
	)

	assert.Equal(t, keyValues(p), []string{"a=1", "b=2", "a=1+3", "a=1+3+4"})
	if calls != 2 {
		t.Errorf("reducer called %d times, want 2 (first value of key is ignored by operator)", calls)
	}
}

func TestReduce_PanicKeepsStateUnchanged(t *testing.T) {
	str := serde.String()
	topo := ktopo.NewTopology()
	ktopo.From(topo, str, str, "in").
		GroupByKey().
		Reduce(func(acc, v string) string {
			if v == "boom" {
				panic("panic")
			}
			return acc + "+" + v
		}).
		To("out", str, str)

	p, _, logs := runRecords(t, topo,
		rec("in", 0, 0, "a", "1"),
		rec("in", 0, 1, "a", "boom"),
		rec("in", 0, 2, "a", "2"),
	)

	assert.Equal(t, keyValues(p), []string{"a=1", "a=1+2"})
	for _, s := range []string{"panic", "operator=reduce-2"} {
		if !strings.Contains(logs, s) {
			t.Errorf("logs do not contain %q:\n%s", s, logs)
		}
	}
}

func TestAggregate_UsesFreshInitialValuePerKey(t *testing.T) {
	str := serde.String()
	topo := ktopo.NewTopology()

	inits := 0
	ktopo.From(topo, str, str, "in").
		GroupByKey().
		Aggregate(
			func() []string {
				inits++
				return make([]string, 0, 4)
			},
			func(_, v string, acc []string) []string { return append(acc, v) },
		).
		To("out", str, serde.JSON[[]string]())

	p, _, _ := runRecords(t, topo,
		rec("in", 0, 0, "a", "x"),
		rec("in", 0, 1, "b", "y"),
		rec("in", 0, 2, "a", "z"),
	)

	assert.Equal(t, keyValues(p), []string{`a=["x"]`, `b=["y"]`, `a=["x","z"]`})
	if inits != 2 {
		t.Errorf("initial called %d times, want 2", inits)
	}
}

func TestAggregate_ChangesValueType(t *testing.T) {
	str := serde.String()
	topo := ktopo.NewTopology()
	ktopo.From(topo, str, str, "in").
		GroupByKey().
		Aggregate(
			func() int { return 100 },
			func(_, v string, acc int) int { return acc + len(v) },
		).
		To("out", str, serde.JSON[int]())

	p, _, _ := runRecords(t, topo,
		rec("in", 0, 0, "a", "ab"),
		rec("in", 0, 1, "a", "cde"),
	)

	assert.Equal(t, keyValues(p), []string{"a=102", "a=105"})
}

func TestSum_SumsIntegersPerKey(t *testing.T) {
	str, num := serde.String(), serde.JSON[int]()
	topo := ktopo.NewTopology()
	ktopo.Sum(ktopo.From(topo, str, num, "in").GroupByKey()).To("out", str, num)

	p, _, _ := runRecords(t, topo,
		rec("in", 0, 0, "a", "5"),
		rec("in", 0, 1, "b", "7"),
		rec("in", 0, 2, "a", "10"),
	)

	assert.Equal(t, keyValues(p), []string{"a=5", "b=7", "a=15"})
}

func TestSum_SumsFloatsPerKey(t *testing.T) {
	str, num := serde.String(), serde.JSON[float64]()
	topo := ktopo.NewTopology()
	ktopo.Sum(ktopo.From(topo, str, num, "in").GroupByKey()).To("out", str, num)

	p, _, _ := runRecords(t, topo,
		rec("in", 0, 0, "a", "1.5"),
		rec("in", 0, 1, "b", "7.5"),
		rec("in", 0, 2, "a", "10.5"),
	)

	assert.Equal(t, keyValues(p), []string{"a=1.5", "b=7.5", "a=12"})
}

func TestAvg_AveragesPerKeyAndReturnsFloat(t *testing.T) {
	str, in, out := serde.String(), serde.JSON[int](), serde.JSON[float64]()
	topo := ktopo.NewTopology()
	ktopo.Avg(ktopo.From(topo, str, in, "in").GroupByKey()).To("out", str, out)

	p, _, _ := runRecords(t, topo,
		rec("in", 0, 0, "a", "1"),
		rec("in", 0, 1, "a", "2"),
		rec("in", 0, 2, "b", "10"),
		rec("in", 0, 3, "a", "3"),
		rec("in", 0, 4, "a", "4"),
	)

	assert.Equal(t, keyValues(p), []string{"a=1", "a=1.5", "b=10", "a=2", "a=2.5"})
}
