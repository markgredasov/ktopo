package kafka

import (
	"context"
	"time"
)

// AnyPartition - значение партиции, при котором партицию выбирает клиент
const AnyPartition int32 = -1

// Header - заголовок сообщения в Kafka
type Header struct {
	Key   string
	Value []byte
}

// Record - сообщение, прочитанное из Kafka
type Record struct {
	Topic     string
	Partition int32
	Offset    int64
	Timestamp time.Time
	Key       []byte
	Value     []byte
	Headers   []Header
}

// ProducerRecord - сообщение для записи в Kafka
type ProducerRecord struct {
	Topic     string
	Partition int32
	Timestamp time.Time
	Key       []byte
	Value     []byte
	Headers   []Header
}

// TopicPartition - топик и партиция для коммита
type TopicPartition struct {
	Topic     string
	Partition int32
}

// TopicPartitionOffset - смещение для коммита
type TopicPartitionOffset struct {
	TopicPartition
	Offset int64
}

// Consumer читает сообщения в составе группы
type Consumer interface {
	Subscribe(ctx context.Context, topics []string) error
	Poll(ctx context.Context, maxRecords int) ([]Record, error)
	Commit(ctx context.Context, offsets []TopicPartitionOffset) error
	Close() error
}

// Producer записывает сообщения в выходные топики
type Producer interface {
	Produce(ctx context.Context, rec ProducerRecord) error
	Flush(ctx context.Context) error
	Close() error
}
