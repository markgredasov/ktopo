package ktopo_test

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/markgredasov/ktopo"
	"github.com/stretchr/testify/assert"

	"github.com/markgredasov/ktopo/kafka"
	"github.com/markgredasov/ktopo/serde"
)

func TestFailFast_StopsWithoutCommitingFailedRecords(t *testing.T) {
	str := serde.String()
	topo := ktopo.NewTopology()

	ktopo.From(topo, str, str, "in").
		Map(func(k, v string) (string, string) {
			if v == "boom" {
				panic("boom")
			}
			return k, v
		}).
		To("out", str, str)

	c := &fakeConsumer{batches: [][]kafka.Record{{
		rec("in", 0, 0, "k", "ok1"),
		rec("in", 0, 1, "k", "boom"),
		rec("in", 0, 2, "k", "ok2"),
	}}}
	p := &fakeProducer{}

	_, err := runApp(t, topo, c, p, ktopo.WithErrorHandler(ktopo.FailFast()))

	var oe *ktopo.OperatorError
	if !errors.As(err, &oe) {
		t.Fatalf("err = %v, want *OperatorError", err)
	}
	if oe.Operator != "map-2" || oe.Meta.Offset != 1 {
		t.Errorf("OperatorError = %+v, want operator map-2 at offset 1", oe)
	}

	assert.Equal(t, values(p.produced), []string{"ok1"})
	if len(c.commits) != 0 {
		t.Errorf("commits = %v, want none: failed message must be processed after restart", c.commits)
	}
	if !c.closed || !p.closed {
		t.Errorf("clients not closed: consumer=%v producer=%v", c.closed, p.closed)
	}
}

func TestFailFast_DefaultStrategy(t *testing.T) {
	str := serde.String()
	topo := ktopo.NewTopology()

	ktopo.From(topo, str, serde.JSON[order](), "in").
		To("out", str, serde.JSON[order]())

	c := &fakeConsumer{batches: [][]kafka.Record{{rec("in", 0, 0, "k", "{not json")}}}
	p := &fakeProducer{}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	c.cancel = cancel

	app, err := ktopo.New(topo,
		ktopo.WithKafkaClients(c, p),
		ktopo.WithLogger(slog.New(slog.DiscardHandler)),
		ktopo.WithShutdownTimeout(time.Second),
	)
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	err = app.Run(ctx)

	var oe *ktopo.OperatorError
	if !errors.As(err, &oe) || oe.Operator != "source-1" {
		t.Fatalf("err = %v, want *OperatorError from source-1", err)
	}
	if len(c.commits) != 0 {
		t.Errorf("commits = %v, want none", c.commits)
	}
}

func TestBackoff(t *testing.T) {
	t.Run("constant", func(t *testing.T) {
		b := ktopo.BackoffConstant(250 * time.Millisecond)
		for _, attempt := range []int{1, 2, 5, 10} {
			if got := b(attempt); got != 250*time.Millisecond {
				t.Errorf("attempt %d: %v, want 250ms", attempt, got)
			}
		}
	})

	t.Run("exponential", func(t *testing.T) {
		b := ktopo.BackoffExponential(100*time.Millisecond, 1*time.Second)
		want := map[int]time.Duration{
			1:   100 * time.Millisecond,
			2:   200 * time.Millisecond,
			3:   400 * time.Millisecond,
			4:   800 * time.Millisecond,
			5:   1 * time.Second,
			100: 1 * time.Second,
		}

		for attempt, w := range want {
			if got := b(attempt); got != w {
				t.Errorf("attempt %d: %v, want %v", attempt, got, want)
			}
		}
	})
}

func TestRetry_SucceedsAfterTransientFailures(t *testing.T) {
	str := serde.String()
	calls := 0
	topo := ktopo.NewTopology()
	ktopo.From(topo, str, str, "in").
		Map(flakyMap(2, &calls)).
		To("out", str, str)

	p := &fakeProducer{}
	c := &fakeConsumer{batches: [][]kafka.Record{{rec("in", 0, 0, "key", "val")}}}
	logs, err := runApp(t, topo, c, p, ktopo.WithErrorHandler(ktopo.Retry(5, ktopo.BackoffConstant(0), ktopo.FailFast())))
	if err != nil {
		t.Fatalf("run: %v", err)
	}

	assert.Equal(t, values(p.produced), []string{"val"})
	if calls != 3 {
		t.Errorf("operator called %d times, want 3", calls)
	}

	for _, s := range []string{"attempt=1", "attempt=2", "action=retry"} {
		if !strings.Contains(logs, s) {
			t.Errorf("logs do not contain %q:\n%s", s, logs)
		}
	}

	if got := c.committed()[kafka.TopicPartition{Topic: "in", Partition: 0}]; got != 1 {
		t.Errorf("commited offset = %d, want 1", got)
	}
}

func TestRetry_ShutdownDuringBackoffIsGraceful(t *testing.T) {
	str := serde.String()
	calls := 0
	topo := ktopo.NewTopology()

	ktopo.From(topo, str, str, "in").
		Map(flakyMap(3, &calls)).
		To("out", str, str)

	c := &fakeConsumer{batches: [][]kafka.Record{{rec("in", 0, 0, "key", "val")}}}
	p := &fakeProducer{}

	handler := ktopo.ErrorHandlerFunc(func(ctx context.Context, fr ktopo.FailedRecord) ktopo.Decision {
		c.cancel()
		return ktopo.DecisionRetry(1 * time.Hour)
	})

	_, err := runApp(t, topo, c, p, ktopo.WithErrorHandler(handler))
	if err != nil {
		t.Fatalf("run: %v, want nil", err)
	}

	if len(c.commits) != 0 {
		t.Errorf("commits = %d, want none", len(c.commits))
	}
}

func TestDLQ_KeepsPayloadAndDescribesFailure(t *testing.T) {
	str := serde.String()
	ord := serde.JSON[order]()
	topo := ktopo.NewTopology()

	ktopo.From(topo, str, ord, "in").
		To("out", str, ord)

	bad := rec("in", 0, 0, "key-1", "{invalid json")
	bad.Headers = []kafka.Header{{Key: "key", Value: []byte("val")}}

	c := &fakeConsumer{batches: [][]kafka.Record{{bad, rec("in", 0, 1, "key-2", `{"id":2}`)}}}
	p := &fakeProducer{}

	if _, err := runApp(t, topo, c, p, ktopo.WithErrorHandler(ktopo.DLQ("dlq"))); err != nil {
		t.Fatalf("run: %v", err)
	}

	byTopic := producedByTopic(p)

	assert.Equal(t, byTopic["out"], []string{`{"id":2}`})
	assert.Equal(t, byTopic["dlq"], []string{"{invalid json"})

	var dead kafka.ProducerRecord
	for _, r := range p.produced {
		if r.Topic == "dlq" {
			dead = r
		}
	}
	if string(dead.Key) != "key-1" {
		t.Errorf("dlq key = %q, want key-1", dead.Key)
	}
	if !dead.Timestamp.Equal(testTime) {
		t.Errorf("dlq timestamp = %v, want %v", dead.Timestamp, testTime)
	}

	if got, _ := headerValue(dead.Headers, "key"); got != "val" {
		t.Errorf("source header key is missed: %q", got)
	}

	wantHeaders := map[string]string{
		ktopo.HeaderDLQAttempts:        "1",
		ktopo.HeaderDLQOperator:        "source-1",
		ktopo.HeaderDLQSourceOffset:    "0",
		ktopo.HeaderDLQSourcePartition: "0",
		ktopo.HeaderDLQSourceTopic:     "in",
	}

	for k, want := range wantHeaders {
		if got, ok := headerValue(dead.Headers, k); !ok || got != want {
			t.Fatalf("header %s = %q (found = %v), want %q", k, got, ok, want)
		}
	}

	if got := c.committed()[kafka.TopicPartition{Topic: "in", Partition: 0}]; got != 2 {
		t.Errorf("commited offset = %d, want 2", got)
	}
}
