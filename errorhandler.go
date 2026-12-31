package ktopo

import (
	"context"
	"slices"
	"strconv"
	"time"

	"github.com/markgredasov/ktopo/kafka"
)

// Заголовки сообщений в Dead Letter Queue.
const (
	HeaderDLQSourceTopic     = "ktopo.dlq.source-topic"
	HeaderDLQSourcePartition = "ktopo.dlq.source-partition"
	HeaderDLQSourceOffset    = "ktopo.dlq.source-offset"
	HeaderDLQOperator        = "ktopo.dlq.operator"
	HeaderDLQError           = "ktopo.dlq.error"
	HeaderDLQAttempts        = "ktopo.dlq.attempts"
)

// FailedRecord - сообщение, обработка которого завершилась ошибкой
type FailedRecord struct {
	Record   kafka.Record
	Operator string
	Err      error
	Attempt  int
}

// Action - стратегия обработки сбойного сообщения
type Action int

const (
	// ActionFail останавливает обработку: Run возвращает ошибку, смещение не фиксируется.
	// Является стратегией по умолчанию
	ActionFail Action = iota
	// ActionSkip пропускает сбойное сообщение и продолжает обработку
	ActionSkip
	// ActionRetry повторяет обработку сообщения после задержки
	ActionRetry
	// ActionDLQ отправляет исходное сообщение в Dead Letter Queue и продолжает обработку
	ActionDLQ
)

// String возвращает стратегию обработки сбойных сообщений в виде строки.
// Используется для логирования.
func (a Action) String() string {
	switch a {
	case ActionSkip:
		return "skip"
	case ActionRetry:
		return "retry"
	case ActionDLQ:
		return "dlq"
	default:
		return "fail"
	}
}

// Decision - решение обработчика ошибок
type Decision struct {
	Action Action
	// Delay - задержка перед повтором (ActionRetry)
	Delay time.Duration
	// Topic - топик dead letter queue (ActionDLQ)
	Topic string
}

// DecisionFail - остановить обработку сообщений
func DecisionFail() Decision {
	return Decision{Action: ActionFail}
}

// DecisionSkip - пропустить обработку сообщения
func DecisionSkip() Decision {
	return Decision{Action: ActionSkip}
}

// DecisionRetry - повторить обработку сообщения через время delay
func DecisionRetry(delay time.Duration) Decision {
	return Decision{Action: ActionRetry, Delay: delay}
}

// DecisionDLQ - отправить сбойное сообщение в Dead Letter Queue
func DecisionDLQ(topic string) Decision {
	return Decision{Action: ActionDLQ, Topic: topic}
}

// ErrorHandler определяет, что делать с сообщением, обработка которого завершилась
// ошибкой. Вызывается после каждой неудачной попытки.
//
// Ошибки записи в Kafka (Produce, Flush, Commit) в обработчик не попадают: они всегда
// останавливают приложение без фиксации смещений.
type ErrorHandler interface {
	Handle(ctx context.Context, f FailedRecord) Decision
}

// ErrorHandlerFunc позволяет использовать функцию как ErrorHandler
type ErrorHandlerFunc func(context.Context, FailedRecord) Decision

// Handle вызывает саму функцию для обработки сбойного сообщения
func (h ErrorHandlerFunc) Handle(ctx context.Context, f FailedRecord) Decision { return h(ctx, f) }

// FailFast останавливает обработку сообщений при первом сбойном сообщении (стратегия по умолчанию)
func FailFast() ErrorHandler {
	return ErrorHandlerFunc(func(_ context.Context, _ FailedRecord) Decision { return DecisionFail() })
}

// Skip пропускает сбойные сообщения
func Skip() ErrorHandler {
	return ErrorHandlerFunc(func(_ context.Context, _ FailedRecord) Decision { return DecisionSkip() })
}

// DLQ отправляет сбойные сообщения в топик topic
func DLQ(topic string) ErrorHandler {
	return ErrorHandlerFunc(func(_ context.Context, _ FailedRecord) Decision { return DecisionDLQ(topic) })
}

// Retry повторяет обработку сообщений maxAttempts раз, выдерживая задержку backoff между попытками
// обработать сообщение. Когда попытки исчерпаны, стратегией обработки ошибок становится then
// (по умолчанию - FailFast()). Если maxAttempts <= 1, значит повторов обработки ошибок не будет.
//
// Повторы имеет смысл применять к временным сбоям. Ошибки сериализации/десериализации повторами
// не исправятся.
func Retry(maxAttempts int, backoff Backoff, then ErrorHandler) ErrorHandler {
	if then == nil {
		then = FailFast()
	}

	return ErrorHandlerFunc(func(ctx context.Context, f FailedRecord) Decision {
		if f.Attempt >= maxAttempts {
			return then.Handle(ctx, f)
		}

		var delay time.Duration
		if backoff != nil {
			delay = backoff(f.Attempt)
		}
		return DecisionRetry(delay)
	})
}

// Backoff возвращает задержку перед следующей попыткой обработки сообщения при стратегии Retry.
// attempt - число уже выполненных попыток
type Backoff func(attempt int) time.Duration

// BackoffConstant задает одинаковую задержку между попытками обработки сообщения при стратегии Retry.
func BackoffConstant(delay time.Duration) Backoff {
	return func(_ int) time.Duration {
		return delay
	}
}

// BackoffExponential задает задержку между попытками обработки сообщения при стратегии Retry,
// удваивающуюся с каждой попыткой
func BackoffExponential(initial, maxDelay time.Duration) Backoff {
	return func(attempt int) time.Duration {
		d := initial
		for i := 1; i < attempt; i++ {
			if d >= maxDelay/2 {
				return maxDelay
			}
			d *= 2
		}
		return min(d, maxDelay)
	}
}

func dlqRecord(topic string, failed FailedRecord) kafka.ProducerRecord {
	rec := failed.Record

	headers := slices.Clone(rec.Headers)
	headers = append(headers,
		kafka.Header{Key: HeaderDLQSourceTopic, Value: []byte(rec.Topic)},
		kafka.Header{Key: HeaderDLQSourcePartition, Value: []byte(strconv.FormatInt(int64(rec.Partition), 10))},
		kafka.Header{Key: HeaderDLQSourceOffset, Value: []byte(strconv.FormatInt(rec.Offset, 10))},
		kafka.Header{Key: HeaderDLQOperator, Value: []byte(failed.Operator)},
		kafka.Header{Key: HeaderDLQAttempts, Value: []byte(strconv.Itoa(failed.Attempt))},
		kafka.Header{Key: HeaderDLQError, Value: []byte(failed.Err.Error())},
	)

	return kafka.ProducerRecord{
		Topic:     topic,
		Partition: rec.Partition,
		Timestamp: rec.Timestamp,
		Key:       rec.Key,
		Value:     rec.Value,
		Headers:   headers,
	}
}
