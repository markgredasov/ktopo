package serde

import (
	"encoding/binary"
	"encoding/json"
	"fmt"
	"math"
)

// numberSize - количество байт для представления числа
const numberSize = 8

// Serde - интерфейс, которому должны удовлетворять сериализаторы/десериализаторы
type Serde[T any] interface {
	Serialize(topic string, v T) ([]byte, error)
	Deserialize(topic string, data []byte) (T, error)
}

type funcSerde[T any] struct {
	ser func(string, T) ([]byte, error)
	de  func(string, []byte) (T, error)
}

func (f funcSerde[T]) Serialize(topic string, v T) ([]byte, error)      { return f.ser(topic, v) }
func (f funcSerde[T]) Deserialize(topic string, data []byte) (T, error) { return f.de(topic, data) }

// New создает экземпляр funcSerde по функциям для сериализации и десериализации
func New[T any](ser func(string, T) ([]byte, error), de func(string, []byte) (T, error)) Serde[T] {
	return funcSerde[T]{ser: ser, de: de}
}

// String создает Serde для сообщения-строки
func String() Serde[string] {
	return New(
		func(_, s string) ([]byte, error) { return []byte(s), nil },
		func(_ string, b []byte) (string, error) { return string(b), nil },
	)
}

// Bytes создает Serde для сообщений в виде сырых байтов
func Bytes() Serde[[]byte] {
	return New(
		func(_ string, b []byte) ([]byte, error) { return b, nil },
		func(_ string, b []byte) ([]byte, error) { return b, nil },
	)
}

// JSON создает Serde для сообщений в формате JSON
func JSON[T any]() Serde[T] {
	return New(
		func(_ string, t T) ([]byte, error) {
			b, err := json.Marshal(&t)
			if err != nil {
				return []byte{}, fmt.Errorf("serde: json marshal: %w", err)
			}
			return b, nil
		},
		func(_ string, b []byte) (T, error) {
			var t T
			if err := json.Unmarshal(b, &t); err != nil {
				return t, fmt.Errorf("serde: json unmarshal: %w", err)
			}
			return t, nil
		},
	)
}

// Int64 создает Serde для сообщений в формате Int64
func Int64() Serde[int64] {
	return New(
		func(_ string, v int64) ([]byte, error) {
			return binary.BigEndian.AppendUint64(nil, uint64(v)), nil // nolint: gosec // побитовое преобразование
		},
		func(_ string, b []byte) (int64, error) {
			if len(b) != numberSize {
				return 0, fmt.Errorf("serde: int64 expects %d bytes, got %d", numberSize, len(b))
			}
			return int64(binary.BigEndian.Uint64(b)), nil // nolint: gosec // побитовое преобразование
		},
	)
}

// Float64 создает Serde для сообщений в формате Float64
func Float64() Serde[float64] {
	return New(
		func(_ string, v float64) ([]byte, error) {
			return binary.BigEndian.AppendUint64(nil, math.Float64bits(v)), nil
		},
		func(_ string, b []byte) (float64, error) {
			if len(b) != numberSize {
				return 0, fmt.Errorf("serde: float64 expects %d bytes, got %d", numberSize, len(b))
			}
			return math.Float64frombits(binary.BigEndian.Uint64(b)), nil
		},
	)
}
