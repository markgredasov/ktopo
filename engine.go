package ktopo

import (
	"context"
	"errors"
	"fmt"
	"log/slog"

	"github.com/markgredasov/ktopo/kafka"
)

// engine исполняет граф топологии: читает сообщения, прогоняет через вершины,
// пишет результат и коммитит смещения
type engine struct {
	topo     *Topology
	set      *settings
	log      *slog.Logger
	consumer kafka.Consumer
	producer kafka.Producer
	pending  map[kafka.TopicPartition]int64
}

func newEngine(t *Topology, s *settings, c kafka.Consumer, p kafka.Producer) *engine {
	return &engine{
		topo:     t,
		set:      s,
		log:      s.logger,
		consumer: c,
		producer: p,
		pending:  make(map[kafka.TopicPartition]int64),
	}
}

func (e *engine) run(ctx context.Context) error {
	err := e.loop(ctx)
	return errors.Join(err, e.shutdown(err == nil)) // nolint:contextcheck // TODO
}

func (e *engine) loop(ctx context.Context) error {
	if err := e.consumer.Subscribe(ctx, e.topo.sourceTopics()); err != nil {
		return fmt.Errorf("ktopo: subscribe: %w", err)
	}

	for {
		recs, err := e.consumer.Poll(ctx, e.set.cfg.MaxPollRecords)
		switch {
		case errors.Is(err, context.Canceled):
			return nil
		case err != nil:
			return fmt.Errorf("ktopo: poll: %w", err)
		}

		for _, rec := range recs {
			if ctx.Err() != nil {
				return nil
			}
			if err := e.handle(ctx, rec); err != nil {
				return err
			}
		}
		if err := e.checkpoint(ctx); err != nil {
			return err
		}
	}
}

func (e *engine) handle(ctx context.Context, rec kafka.Record) error {
	if err := e.process(ctx, rec); err != nil {
		if errors.Is(err, errProduce) {
			return err
		}
		oe := toOperatorError(err, rec)
		e.log.Error("record processing failed",
			"operator", oe.Operator, "topic", oe.Meta.Topic,
			"partition", oe.Meta.Partition, "offset", oe.Meta.Offset, "error", oe.Err)
	}
	e.pending[kafka.TopicPartition{Topic: rec.Topic, Partition: rec.Partition}] = rec.Offset + 1
	return nil
}

func (e *engine) process(ctx context.Context, rec kafka.Record) error {
	src, ok := e.topo.sources[rec.Topic]
	if !ok {
		return nil
	}

	envelope, err := src.decode(rec)
	if err != nil {
		return &OperatorError{Operator: src.node.name, Meta: metaOf(rec), Err: err}
	}
	return e.dispatch(ctx, src.node, envelope)
}

func (e *engine) dispatch(ctx context.Context, n *node, en envelope) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = &OperatorError{Operator: n.name, Meta: en.meta, Err: fmt.Errorf("panic: %v", r)}
		}
	}()

	switch {
	case n.sink != nil:
		rec, encErr := n.sink.encode(en)
		if encErr != nil {
			return wrapOpErr(n, en, encErr)
		}
		if err := e.producer.Produce(ctx, rec); err != nil {
			return fmt.Errorf("%w: %w", errProduce, wrapOpErr(n, en, err))
		}
		return nil
	case n.op == nil:
		return wrapOpErr(n, en, errors.New("operator has no implementation"))
	}

	emit := func(ctx context.Context, out envelope) error {
		for _, child := range n.next {
			if err := e.dispatch(ctx, child, out); err != nil {
				return err
			}
		}
		return nil
	}

	return wrapOpErr(n, en, n.op(ctx, en, emit))
}

func toOperatorError(err error, rec kafka.Record) *OperatorError {
	var oe *OperatorError
	if errors.As(err, &oe) {
		return oe
	}
	return &OperatorError{Operator: "unknown", Meta: metaOf(rec), Err: err}
}

func wrapOpErr(n *node, e envelope, err error) error {
	if err == nil {
		return nil
	}

	var oe *OperatorError
	if errors.As(err, &oe) {
		return err
	}

	return &OperatorError{Operator: n.name, Meta: e.meta, Err: err}
}

func metaOf(r kafka.Record) Meta {
	return Meta{Topic: r.Topic, Partition: r.Partition, Offset: r.Offset, Timestamp: r.Timestamp}
}

func (e *engine) checkpoint(ctx context.Context) error {
	if err := e.producer.Flush(ctx); err != nil {
		return fmt.Errorf("ktopo: flush producer: %w", err)
	}
	if len(e.pending) == 0 {
		return nil
	}

	offs := make([]kafka.TopicPartitionOffset, 0, len(e.pending))
	for tp, off := range e.pending {
		offs = append(offs, kafka.TopicPartitionOffset{TopicPartition: tp, Offset: off})
	}

	if err := e.consumer.Commit(ctx, offs); err != nil {
		return fmt.Errorf("ktopo: commit: %w", err)
	}

	clear(e.pending)

	return nil
}

func (e *engine) shutdown(commit bool) error {
	ctx, cancel := context.WithTimeout(context.Background(), e.set.cfg.ShutdownTimeout)
	defer cancel()

	var cpErr error
	if commit {
		cpErr = e.checkpoint(ctx)
	}

	return errors.Join(cpErr, e.consumer.Close(), e.producer.Close())
}
