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

func TestMinMax_Integers(t *testing.T) {
	str, num := serde.String(), serde.JSON[int]()

	tests := []struct {
		name  string
		build func(g ktopo.GroupedStream[string, int]) *ktopo.Stream[string, int]
		want  []string
	}{
		{"min", ktopo.Min[string, int], []string{"a=5", "a=3", "a=3"}},
		{"max", ktopo.Max[string, int], []string{"a=5", "a=5", "a=8"}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			topo := ktopo.NewTopology()
			tt.build(ktopo.From(topo, str, num, "in").GroupByKey()).To("out", str, num)

			p, _, _ := runRecords(t, topo,
				rec("in", 0, 0, "a", "5"),
				rec("in", 0, 1, "a", "3"),
				rec("in", 0, 2, "a", "8"),
			)

			assert.Equal(t, keyValues(p), tt.want)
		})
	}
}

func TestMinMax_Strings(t *testing.T) {
	str := serde.String()

	tests := []struct {
		name  string
		build func(g ktopo.GroupedStream[string, string]) *ktopo.Stream[string, string]
		want  []string
	}{
		{"min", ktopo.Min[string, string], []string{"a=pear", "a=apple", "a=apple"}},
		{"max", ktopo.Max[string, string], []string{"a=pear", "a=pear", "a=zebra"}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			topo := ktopo.NewTopology()
			tt.build(ktopo.From(topo, str, str, "in").GroupByKey()).To("out", str, str)

			p, _, _ := runRecords(t, topo,
				rec("in", 0, 0, "a", "pear"),
				rec("in", 0, 1, "a", "apple"),
				rec("in", 0, 2, "a", "zebra"),
			)

			assert.Equal(t, keyValues(p), tt.want)
		})
	}
}

func TestDistinct_DropsDuplicatesWithinRetention(t *testing.T) {
	str := serde.String()
	topo := ktopo.NewTopology()
	ktopo.From(topo, str, str, "in").
		Distinct(10*time.Second).
		To("out", str, str)

	t0 := testTime
	p, _, _ := runRecords(t, topo,
		recAt(0, "a", "first", t0),
		recAt(1, "a", "dup1", t0.Add(1*time.Second)),
		recAt(2, "b", "other", t0.Add(2*time.Second)),
		recAt(3, "a", "dup2", t0.Add(5*time.Second)),
	)

	assert.Equal(t, values(p.produced), []string{"first", "other"})
}

func TestDistinct_PassesKeyAgainAfterRetention(t *testing.T) {
	str := serde.String()
	topo := ktopo.NewTopology()
	ktopo.From(topo, str, str, "in").
		Distinct(10*time.Second).
		To("out", str, str)

	t0 := testTime

	p, _, _ := runRecords(t, topo,
		recAt(0, "a", "first", t0),
		recAt(1, "a", "dup1", t0.Add(5*time.Second)),
		recAt(2, "a", "second", t0.Add(10*time.Second)),
		recAt(3, "a", "dup2", t0.Add(12*time.Second)),
		recAt(4, "a", "third", t0.Add(25*time.Second)),
	)

	assert.Equal(t, values(p.produced), []string{"first", "second", "third"})
}

func TestDistinct_ForgetsExpiredKeysAndKeepsOthers(t *testing.T) {
	str := serde.String()
	topo := ktopo.NewTopology()
	ktopo.From(topo, str, str, "in").
		Distinct(10*time.Second).
		To("out", str, str)

	t0 := testTime

	p, _, _ := runRecords(t, topo,
		recAt(0, "a", "a1", t0),
		recAt(1, "b", "b1", t0.Add(5*time.Second)),
		recAt(2, "a", "a2", t0.Add(10*time.Second)),
		recAt(3, "c", "c1", t0.Add(12*time.Second)),
		recAt(4, "b", "b-dup", t0.Add(13*time.Second)),
	)

	assert.Equal(t, values(p.produced), []string{"a1", "b1", "a2", "c1"})
}

func TestDistinct_RetentionMustBePositive(t *testing.T) {
	str := serde.String()

	for _, retention := range []time.Duration{0, -time.Second} {
		topo := ktopo.NewTopology()
		ktopo.From(topo, str, str, "in").Distinct(retention)

		err := topo.Validate()
		if err == nil || !strings.Contains(err.Error(), "retention must be positive") {
			t.Errorf("retention %v: Validate() = %v, want error about retention", retention, err)
		}
	}
}

func TestStateful_NotComparableKeyIsValidationError(t *testing.T) {
	str := serde.String()
	bs := serde.Bytes()

	tests := []struct {
		name  string
		build func(topo *ktopo.Topology)
	}{
		{name: "GroupByKey", build: func(topo *ktopo.Topology) { ktopo.From(topo, bs, str, "in").GroupByKey() }},
		{name: "Distinct", build: func(topo *ktopo.Topology) { ktopo.From(topo, bs, str, "in").Distinct(time.Hour) }},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			topo := ktopo.NewTopology()
			tt.build(topo)

			err := topo.Validate()
			assert.Error(t, err)
			for _, s := range []string{tt.name, "not comparable"} {
				assert.ErrorContains(t, err, s)
			}
		})
	}
}
