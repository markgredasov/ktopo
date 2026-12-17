package ktopo

import (
	"errors"
	"fmt"
)

// errProduce помечает ошибки записи в Kafka
var errProduce = errors.New("ktopo: produce failed")

// OperatorError - ошибка обработки сообщения с данными об операторе,
// метаинформации (топик, партиция, смещение, время)
type OperatorError struct {
	Operator string
	Meta     Meta
	Err      error
}

func (e *OperatorError) Error() string {
	return fmt.Sprintf("kflow: operator %q failed at %s[%d]@%d: %v",
		e.Operator, e.Meta.Topic, e.Meta.Partition, e.Meta.Offset, e.Err)
}

func (e *OperatorError) Unwrap() error { return e.Err }
