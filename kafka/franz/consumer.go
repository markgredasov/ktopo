package kafkafranz

import (
	"context"
	"fmt"
	"log/slog"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/markgredasov/ktopo/kafka"
)

type consumer struct {
	client *kgo.Client
	log    *slog.Logger
}

// Subscribe добавляет топики, партиции сами распределятся по потребителям, состоящим в одной группе
func (c *consumer) Subscribe(_ context.Context, topics []string) error {
	c.client.AddConsumeTopics(topics...)
	c.log.Info("consumer subscribed", "topics", topics)
	return nil
}

// Poll читает сообщения, блокируясь до появления данных или отмены контекста
func (c *consumer) Poll(ctx context.Context, maxRecords int) ([]kafka.Record, error) {
	fetches := c.client.PollRecords(ctx, maxRecords)
	if fetches.IsClientClosed() {
		return nil, fmt.Errorf("kafkafranz: consumer is closed")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if errs := fetches.Errors(); len(errs) > 0 {
		return nil, fmt.Errorf("kafkafranz: fetch %s[%d]: %w", errs[0].Topic, errs[0].Partition, errs[0].Err)
	}

	out := make([]kafka.Record, 0, maxRecords)
	fetches.EachRecord(func(r *kgo.Record) {
		out = append(out, toAppRecord(r))
	})

	return out, nil
}

// Commit синхронно фиксирует смещения
func (c *consumer) Commit(ctx context.Context, offsets []kafka.TopicPartitionOffset) error {
	if len(offsets) == 0 {
		return nil
	}

	m := make(map[string]map[int32]kgo.EpochOffset)
	for _, o := range offsets {
		if m[o.Topic] == nil {
			m[o.Topic] = make(map[int32]kgo.EpochOffset)
		}
		m[o.Topic][o.Partition] = kgo.EpochOffset{Epoch: -1, Offset: o.Offset}
	}

	var commitErr error
	c.client.CommitOffsetsSync(ctx, m, func(_ *kgo.Client, _ *kmsg.OffsetCommitRequest, resp *kmsg.OffsetCommitResponse, err error) {
		if err != nil {
			commitErr = err
			return
		}

		for _, t := range resp.Topics {
			for _, p := range t.Partitions {
				if e := kerr.ErrorForCode(p.ErrorCode); e != nil {
					commitErr = fmt.Errorf("%s[%d]: %w", t.Topic, p.Partition, e)
				}
			}
		}
	})

	return commitErr
}

// Close закрывает потребителя, выходя из группы
func (c *consumer) Close() error {
	c.client.Close()
	return nil
}

func toAppRecord(r *kgo.Record) kafka.Record {
	rec := kafka.Record{
		Topic:     r.Topic,
		Partition: r.Partition,
		Offset:    r.Offset,
		Timestamp: r.Timestamp,
		Key:       r.Key,
		Value:     r.Value,
	}

	for _, header := range r.Headers {
		rec.Headers = append(rec.Headers, kafka.Header{
			Key:   header.Key,
			Value: header.Value,
		})
	}

	return rec
}
