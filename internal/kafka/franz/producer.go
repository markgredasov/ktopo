package kafkafranz

import (
	"context"
	"log"
	"sync"

	"github.com/markgredasov/ktopo/internal/kafka"
	"github.com/twmb/franz-go/pkg/kgo"
)

type producer struct {
	client *kgo.Client

	mu  sync.Mutex
	err error
}

// Produce буферизирует сообщение, результат приходит асинхронно и сообщается при
// следующем Flush
func (p *producer) Produce(ctx context.Context, rec kafka.ProducerRecord) error {
	log.Println("producer created message")
	r := toFranzRecord(rec)

	p.client.Produce(ctx, r, func(r *kgo.Record, err error) {
		if err == nil {
			return
		}
		p.mu.Lock()
		if p.err == nil {
			p.err = err
		}
		p.mu.Unlock()
	})

	return nil
}

// Flush ждет подтверждения всех записей и возвращает первую ошибку доставки
func (p *producer) Flush(ctx context.Context) error {
	if err := p.client.Flush(ctx); err != nil {
		return err
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	err := p.err
	p.err = nil
	return err
}

func (p *producer) Close() error {
	p.client.Close()
	return nil
}

func toFranzRecord(r kafka.ProducerRecord) *kgo.Record {
	rec := &kgo.Record{
		Key:       r.Key,
		Value:     r.Value,
		Timestamp: r.Timestamp,
		Topic:     r.Topic,
	}

	for _, header := range r.Headers {
		rec.Headers = append(rec.Headers, kgo.RecordHeader{Key: header.Key, Value: header.Value})
	}

	return rec
}
