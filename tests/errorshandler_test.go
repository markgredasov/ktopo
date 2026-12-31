package ktopo_test

import (
	"context"
	"errors"
	"log/slog"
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
