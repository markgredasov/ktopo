package ktopo_test

import (
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/markgredasov/ktopo"

	"github.com/markgredasov/ktopo/kafka"
	"github.com/markgredasov/ktopo/serde"
)

// producedByTopic группирует значения записанных сообщений по выходному топику.
func producedByTopic(p *fakeProducer) map[string][]string {
	out := map[string][]string{}
	for _, r := range p.produced {
		out[r.Topic] = append(out[r.Topic], string(r.Value))
	}
	return out
}

func TestMapKey_MappingOnlyKeys(t *testing.T) {
	str := serde.String()
	topo := ktopo.NewTopology()

	ktopo.From(topo, str, str, "in").
		MapKey(func(k, _ string) string { return k + "out" }).
		To("out", str, str)

	c := &fakeConsumer{batches: [][]kafka.Record{{
		rec("in", 0, 0, "key1", "a"),
		rec("in", 0, 1, "key2", "ab"),
		rec("in", 0, 2, "key3", "abc"),
	}}}
	p := &fakeProducer{}

	if _, err := runApp(t, topo, c, p); err != nil {
		t.Fatalf("Run: %v", err)
	}

	gotKeys := keys(p.produced)
	wantKeys := []string{"key1out", "key2out", "key3out"}
	if !slices.Equal(gotKeys, wantKeys) {
		t.Errorf("produced = %v, want %v", gotKeys, wantKeys)
	}

	gotValues := values(p.produced)
	wantValues := []string{"a", "ab", "abc"}
	if !slices.Equal(gotValues, wantValues) {
		t.Errorf("produced = %v, want %v", gotValues, wantValues)
	}
}

func TestMapValue_MappingOnlyValues(t *testing.T) {
	str := serde.String()
	topo := ktopo.NewTopology()

	ktopo.From(topo, str, str, "in").
		MapValue(func(_, v string) string { return v + "out" }).
		To("out", str, str)

	c := &fakeConsumer{batches: [][]kafka.Record{{
		rec("in", 0, 0, "key1", "val1"),
		rec("in", 0, 1, "key2", "val2"),
		rec("in", 0, 2, "key3", "val3"),
	}}}
	p := &fakeProducer{}

	if _, err := runApp(t, topo, c, p); err != nil {
		t.Fatalf("Run: %v", err)
	}

	gotKeys := keys(p.produced)
	wantKeys := []string{"key1", "key2", "key3"}
	if !slices.Equal(gotKeys, wantKeys) {
		t.Errorf("produced = %v, want %v", gotKeys, wantKeys)
	}

	gotValues := values(p.produced)
	wantValues := []string{"val1out", "val2out", "val3out"}
	if !slices.Equal(gotValues, wantValues) {
		t.Errorf("produced = %v, want %v", gotValues, wantValues)
	}
}

func TestBranch_RoutesToFirstMatchingBranch(t *testing.T) {
	str := serde.String()
	topo := ktopo.NewTopology()
	branches := ktopo.From(topo, str, str, "in").Branch(
		func(_, v string) bool { return len(v) < 3 },
		func(_, v string) bool { return len(v) < 6 },
		func(_, _ string) bool { return true },
	)
	branches[0].To("short", str, str)
	branches[1].To("mid", str, str)
	branches[2].To("rest", str, str)

	p, _, _ := runRecords(t, topo,
		rec("in", 0, 0, "k", "a"),
		rec("in", 0, 1, "k", "abcde"),
		rec("in", 0, 2, "k", "abcdefg"),
		rec("in", 0, 3, "k", "bc"),
	)

	want := map[string][]string{
		"short": {"a", "bc"},
		"mid":   {"abcde"},
		"rest":  {"abcdefg"},
	}
	if got := producedByTopic(p); !reflect.DeepEqual(got, want) {
		t.Errorf("produced by topic = %v, want %v", got, want)
	}
}

func TestBranch_ReturnsOneStreamPerPredicate(t *testing.T) {
	str := serde.String()
	always := func(_, _ string) bool { return true }

	topo := ktopo.NewTopology()
	s := ktopo.From(topo, str, str, "in")

	if got := len(s.Branch(always, always, always)); got != 3 {
		t.Errorf("len(Branch(3 preds)) = %d, want 3", got)
	}
	if got := len(s.Branch()); got != 0 {
		t.Errorf("len(Branch()) = %d, want 0", got)
	}
	if err := topo.Validate(); err != nil {
		t.Errorf("Validate() = %v, want nil", err)
	}
}

func TestBranch_RecordMatchingNoBranchIsDroppedAndCommitted(t *testing.T) {
	str := serde.String()
	topo := ktopo.NewTopology()
	branches := ktopo.From(topo, str, str, "in").Branch(
		func(_, v string) bool { return v == "yes" },
	)
	branches[0].To("out", str, str)

	p, c, logs := runRecords(t, topo,
		rec("in", 0, 0, "k", "yes"),
		rec("in", 0, 1, "k", "no"),
	)

	if got, want := values(p.produced), []string{"yes"}; !slices.Equal(got, want) {
		t.Errorf("produced = %v, want %v", got, want)
	}
	if strings.Contains(logs, "record processing failed") {
		t.Errorf("dropping a record is not an error, logs:\n%s", logs)
	}
	if got := c.committed()[kafka.TopicPartition{Topic: "in", Partition: 0}]; got != 2 {
		t.Errorf("committed offset = %d, want 2", got)
	}
}

func TestBranch_PredicatesReceiveKeyAndValue(t *testing.T) {
	str := serde.String()
	topo := ktopo.NewTopology()
	branches := ktopo.From(topo, str, str, "in").Branch(
		func(k, v string) bool { return k == "vip" && v == "v" },
	)
	branches[0].To("out", str, str)

	p, _, _ := runRecords(t, topo,
		rec("in", 0, 0, "vip", "v"),
		rec("in", 0, 1, "other", "v"),
	)

	if len(p.produced) != 1 || string(p.produced[0].Key) != "vip" {
		t.Errorf("produced = %+v, want one record with key vip", p.produced)
	}
}

func TestBranch_PredicatePanicIsRecovered(t *testing.T) {
	str := serde.String()
	topo := ktopo.NewTopology()
	branches := ktopo.From(topo, str, str, "in").Branch(
		func(_, v string) bool {
			if v == "boom" {
				panic("kaboom")
			}
			return v == "x"
		},
		func(_, _ string) bool { return true },
	)
	branches[0].To("x", str, str)
	branches[1].To("rest", str, str)

	p, _, logs := runRecords(t, topo,
		rec("in", 0, 0, "k", "boom"),
		rec("in", 0, 1, "k", "ok"),
	)

	want := map[string][]string{"rest": {"ok"}}
	if got := producedByTopic(p); !reflect.DeepEqual(got, want) {
		t.Errorf("produced by topic = %v, want %v", got, want)
	}
	for _, s := range []string{"kaboom", "operator=branch-2"} {
		if !strings.Contains(logs, s) {
			t.Errorf("logs do not contain %q:\n%s", s, logs)
		}
	}
}

func TestMerge_CombinesSeveralSources(t *testing.T) {
	str := serde.String()
	topo := ktopo.NewTopology()
	a := ktopo.From(topo, str, str, "a")
	b := ktopo.From(topo, str, str, "b")
	c := ktopo.From(topo, str, str, "c")

	merged := a.Merge(*b, *c)
	merged.To("out", str, str)

	p, cons, _ := runRecords(t, topo,
		rec("a", 0, 0, "k", "1"),
		rec("b", 0, 0, "k", "2"),
		rec("c", 0, 0, "k", "3"),
	)

	if got, want := values(p.produced), []string{"1", "2", "3"}; !slices.Equal(got, want) {
		t.Errorf("produced = %v, want %v", got, want)
	}
	if want := []string{"a", "b", "c"}; !slices.Equal(cons.subscribed, want) {
		t.Errorf("subscribed = %v, want %v", cons.subscribed, want)
	}
}

func TestMerge_WithoutOthersPassesRecordsThrough(t *testing.T) {
	str := serde.String()
	topo := ktopo.NewTopology()
	merged := ktopo.From(topo, str, str, "in").Merge()
	merged.To("out", str, str)

	p, _, _ := runRecords(t, topo, rec("in", 0, 0, "k", "v"))

	if got, want := values(p.produced), []string{"v"}; !slices.Equal(got, want) {
		t.Errorf("produced = %v, want %v", got, want)
	}
}

func TestMerge_RecordArrivingByTwoPathsIsEmittedTwice(t *testing.T) {
	str := serde.String()
	topo := ktopo.NewTopology()
	s := ktopo.From(topo, str, str, "in")
	merged := s.Merge(*s.Filter(func(_, _ string) bool { return true }))
	merged.To("out", str, str)

	p, _, _ := runRecords(t, topo, rec("in", 0, 0, "k", "v"))

	if got, want := values(p.produced), []string{"v", "v"}; !slices.Equal(got, want) {
		t.Errorf("produced = %v, want %v", got, want)
	}
}

func TestMerge_StreamsOfDifferentTopologiesIsValidationError(t *testing.T) {
	str := serde.String()
	topo1, topo2 := ktopo.NewTopology(), ktopo.NewTopology()
	s1 := ktopo.From(topo1, str, str, "a")
	s2 := ktopo.From(topo2, str, str, "b")

	s1.Merge(*s2)

	err := topo1.Validate()
	if err == nil || !strings.Contains(err.Error(), "different topologies") {
		t.Fatalf("Validate() = %v, want error about different topologies", err)
	}
	if err := topo2.Validate(); err != nil {
		t.Errorf("second topology must stay valid, got %v", err)
	}
}

func TestBranchThenMerge_ReunitesTransformedBranches(t *testing.T) {
	str := serde.String()
	topo := ktopo.NewTopology()

	branches := ktopo.From(topo, str, str, "in").Branch(
		func(_, v string) bool { return strings.HasPrefix(v, "a") },
		func(_, _ string) bool { return true },
	)
	excited := branches[0].Map(func(k, v string) (string, string) { return k, v + "!" })
	asking := branches[1].Map(func(k, v string) (string, string) { return k, v + "?" })

	merged := excited.Merge(*asking)
	merged.To("out", str, str)

	p, _, _ := runRecords(t, topo,
		rec("in", 0, 0, "k", "apple"),
		rec("in", 0, 1, "k", "banana"),
		rec("in", 0, 2, "k", "avocado"),
	)

	want := []string{"apple!", "banana?", "avocado!"}
	if got := values(p.produced); !slices.Equal(got, want) {
		t.Errorf("produced = %v, want %v", got, want)
	}
}
