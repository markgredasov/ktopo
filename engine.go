package ktopo

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/markgredasov/ktopo/kafka"
)

const maxLoggedContent = 1024

// engine исполняет граф топологии: читает сообщения, прогоняет через вершины,
// пишет результат и коммитит смещения
type engine struct {
	topo       *Topology
	set        *settings
	log        *slog.Logger
	consumer   kafka.Consumer
	producer   kafka.Producer
	pending    map[kafka.TopicPartition]int64
	errHandler ErrorHandler
	sleep      func(ctx context.Context, d time.Duration) error
}

func newEngine(t *Topology, s *settings, c kafka.Consumer, p kafka.Producer) *engine {
	return &engine{
		topo:       t,
		set:        s,
		log:        s.logger,
		consumer:   c,
		producer:   p,
		pending:    make(map[kafka.TopicPartition]int64),
		errHandler: orFailFast(s.errHandler),
		sleep:      sleepCtx,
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
				if ctx.Err() != nil && errors.Is(err, ctx.Err()) {
					return nil
				}
				return err
			}
		}
		if err := e.checkpoint(ctx); err != nil {
			return err
		}
	}
}

func (e *engine) handle(ctx context.Context, rec kafka.Record) error {
	if err := e.processRecord(ctx, rec); err != nil {
		return err
	}
	e.pending[kafka.TopicPartition{Topic: rec.Topic, Partition: rec.Partition}] = rec.Offset + 1
	return nil
}

func (e *engine) processRecord(ctx context.Context, rec kafka.Record) error {
	for attempt := 1; ; attempt++ {
		err := e.process(ctx, rec)
		if err == nil {
			return nil
		}

		if errors.Is(err, errProduce) {
			return err
		}

		oe := toOperatorError(err, rec)
		failed := FailedRecord{Record: rec, Operator: oe.Operator, Err: err, Attempt: attempt}
		d := e.decide(ctx, failed)
		e.logFailure(ctx, failed, d)

		switch d.Action {
		case ActionSkip:
			return nil
		case ActionRetry:
			if err := e.sleep(ctx, d.Delay); err != nil {
				return err
			}
		case ActionDLQ:
			return e.sendToDLQ(ctx, d.Topic, failed)
		default:
			return fmt.Errorf("ktopo: processing stopped: %w", err)
		}
	}
}

func (e *engine) decide(ctx context.Context, f FailedRecord) Decision {
	d := e.errHandler.Handle(ctx, f)

	if d.Action == ActionDLQ && d.Topic == "" {
		e.log.Error("error handler returned DLQ decision without topic, stopping")
		return DecisionFail()
	}
	return d
}

func (e *engine) logFailure(ctx context.Context, failed FailedRecord, d Decision) {
	attrs := []any{
		"operator", failed.Operator,
		"topic", failed.Record.Topic,
		"partition", failed.Record.Partition,
		"offset", failed.Record.Offset,
		"attempt", failed.Attempt,
		"action", d.Action.String(),
		"error", failed.Err,
	}

	if e.set.failContent {
		attrs = append(attrs, "key", loggedContent(failed.Record.Key), "value", loggedContent(failed.Record.Value))
	}

	e.log.Log(ctx, e.set.failLevel, "record processing failed", attrs...)
}

func loggedContent(b []byte) string {
	if len(b) > maxLoggedContent {
		return string(b[:maxLoggedContent]) + "... (truncated)"
	}
	return string(b)
}

func (e *engine) sendToDLQ(ctx context.Context, topic string, failed FailedRecord) error {
	if err := e.producer.Produce(ctx, dlqRecord(topic, failed)); err != nil {
		return fmt.Errorf("%w: dead letter queue %q: %w", errProduce, topic, err)
	}
	return nil
}

func orFailFast(h ErrorHandler) ErrorHandler {
	if h == nil {
		return FailFast()
	}
	return h
}

func sleepCtx(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return ctx.Err()
	}

	t := time.NewTimer(d)
	defer t.Stop()

	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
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
