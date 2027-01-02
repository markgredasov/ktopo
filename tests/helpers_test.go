package ktopo_test

import (
	"bytes"
	"context"
	"log/slog"
	"testing"
	"time"

	"github.com/markgredasov/ktopo"

	"github.com/markgredasov/ktopo/kafka"
)

var testTime = time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)

// eventLog общий для consumer и producer: позволяет проверить порядок вызовов
type eventLog struct{ events []string }

func (l *eventLog) add(e string) {
	if l != nil {
		l.events = append(l.events, e)
	}
}

// fakeConsumer отдает заранее заданные пачки сообщений. Когда пачки заканчиваются,
// отменяет контекст - так engine штатно завершает работу.
type fakeConsumer struct {
	batches      [][]kafka.Record
	subscribeErr error
	pollErr      error
	commitErr    error
	log          *eventLog
	cancel       context.CancelFunc

	subscribed []string
	commits    [][]kafka.TopicPartitionOffset
	closed     bool
}

func (c *fakeConsumer) Subscribe(_ context.Context, topics []string) error {
	c.subscribed = topics
	return c.subscribeErr
}

func (c *fakeConsumer) Poll(ctx context.Context, _ int) ([]kafka.Record, error) {
	if c.pollErr != nil {
		return nil, c.pollErr
	}
	if len(c.batches) == 0 {
		c.cancel()
		return nil, ctx.Err()
	}
	b := c.batches[0]
	c.batches = c.batches[1:]
	return b, nil
}

func (c *fakeConsumer) Commit(_ context.Context, offs []kafka.TopicPartitionOffset) error {
	c.log.add("commit")
	c.commits = append(c.commits, offs)
	return c.commitErr
}

func (c *fakeConsumer) Close() error { c.closed = true; return nil }

// committed сводит все коммиты в одну мапу "топик-партиция -> смещение".
func (c *fakeConsumer) committed() map[kafka.TopicPartition]int64 {
	out := make(map[kafka.TopicPartition]int64)
	for _, batch := range c.commits {
		for _, o := range batch {
			out[o.TopicPartition] = o.Offset
		}
	}
	return out
}

type fakeProducer struct {
	produceErr   error
	flushErr     error
	flushErrOnce error
	log          *eventLog

	produced []kafka.ProducerRecord
	flushes  int
	closed   bool
}

func (p *fakeProducer) Produce(_ context.Context, rec kafka.ProducerRecord) error {
	if p.produceErr != nil {
		return p.produceErr
	}
	p.produced = append(p.produced, rec)
	return nil
}

func (p *fakeProducer) Flush(context.Context) error {
	p.log.add("flush")
	p.flushes++
	if p.flushErrOnce != nil {
		err := p.flushErrOnce
		p.flushErrOnce = nil
		return err
	}
	return p.flushErr
}

func (p *fakeProducer) Close() error { p.closed = true; return nil }

// rec - короткий конструктор входного сообщения.
func rec(topic string, partition int32, offset int64, key, value string) kafka.Record {
	return kafka.Record{
		Topic:     topic,
		Partition: partition,
		Offset:    offset,
		Timestamp: testTime,
		Key:       []byte(key),
		Value:     []byte(value),
	}
}

// recAt - сообщение из топика in с заданной временной меткой.
func recAt(offset int64, key, value string, ts time.Time) kafka.Record {
	r := rec("in", 0, offset, key, value)
	r.Timestamp = ts
	return r
}

// values возвращает значения записанных сообщений строками.
func values(recs []kafka.ProducerRecord) []string {
	out := make([]string, 0, len(recs))
	for _, r := range recs {
		out = append(out, string(r.Value))
	}
	return out
}

// keys возвращает ключи записанных сообщений строками.
func keys(recs []kafka.ProducerRecord) []string {
	out := make([]string, 0, len(recs))
	for _, r := range recs {
		out = append(out, string(r.Key))
	}
	return out
}

// keyValues возвращает записанные сообщения в виде "ключ=значение".
func keyValues(p *fakeProducer) []string {
	out := make([]string, 0, len(p.produced))
	for _, r := range p.produced {
		out = append(out, string(r.Key)+"="+string(r.Value))
	}
	return out
}

// runApp собирает приложение с фейковыми клиентами и запускает его до
// исчерпания сообщений. Возвращает текст логов и ошибку Run.
func runApp(t *testing.T, topo *ktopo.Topology, c *fakeConsumer, p *fakeProducer, opts ...ktopo.Option) (string, error) {
	t.Helper()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	c.cancel = cancel

	var logs bytes.Buffer
	base := []ktopo.Option{
		ktopo.WithKafkaClients(c, p),
		ktopo.WithLogger(slog.New(slog.NewTextHandler(&logs, nil))),
		ktopo.WithShutdownTimeout(time.Second),
		ktopo.WithErrorHandler(ktopo.Skip()),
	}

	app, err := ktopo.New(topo, append(base, opts...)...)
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	err = app.Run(ctx)
	return logs.String(), err
}

func flakyMap(fallTimes int, calls *int) func(k, v string) (string, string) {
	return func(k, v string) (string, string) {
		*calls++
		if *calls <= fallTimes {
			panic("transient")
		}
		return k, v
	}
}

func headerValue(headers []kafka.Header, key string) (string, bool) {
	for _, h := range headers {
		if h.Key == key {
			return string(h.Value), true
		}
	}
	return "", false
}
