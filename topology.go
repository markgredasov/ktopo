package ktopo

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"

	"github.com/markgredasov/ktopo/internal/kafka"
)

type emitFunc func(ctx context.Context, e envelope) error

type opFunc func(ctx context.Context, e envelope, emit emitFunc) error

type node struct {
	name string
	op   opFunc
	sink *sinkSpec
	next []*node
}

type sourceSpec struct {
	topics []string
	node   *node
	decode func(kafka.Record) (envelope, error)
}

type sinkSpec struct {
	topic  string
	encode func(envelope) (kafka.ProducerRecord, error)
}

// Topology - декларативное описание конвейера обработки
type Topology struct {
	seq        int
	sources    map[string]*sourceSpec
	sourceList []*sourceSpec
	errs       []error
}

// NewTopology создает пустую топологию
func NewTopology() *Topology {
	return &Topology{sources: make(map[string]*sourceSpec)}
}

// Validate проверяет топологию на корректность построения
func (t *Topology) Validate() error {
	if len(t.sources) == 0 {
		return fmt.Errorf("ktopo: topology has no sources")
	}

	errs := slices.Clone(t.errs)
	return errors.Join(errs...)
}

func (t *Topology) addNode(kind string, op opFunc, parents ...*node) *node {
	t.seq++
	n := &node{name: fmt.Sprintf("%s-%d", kind, t.seq), op: op}
	for _, p := range parents {
		p.next = append(p.next, n)
	}
	return n
}

func (t *Topology) fail(err error) {
	t.errs = append(t.errs, err)
}

func (t *Topology) sourceTopics() []string {
	return slices.Sorted(maps.Keys(t.sources))
}
