package ktopo

import (
	"time"

	"github.com/markgredasov/ktopo/kafka"
)

// Meta - мета-информация о сообщении
type Meta struct {
	Topic     string
	Partition int32
	Offset    int64
	Timestamp time.Time
}

// KV - пара "ключ-значение".
type KV[K, V any] struct {
	Key   K
	Value V
}

type envelope struct {
	key, value any
	headers    []kafka.Header
	meta       Meta
}

func unwrap[K, V any](e envelope) (K, V) {
	k, _ := e.key.(K)
	v, _ := e.value.(V)
	return k, v
}
