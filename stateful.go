package ktopo

import (
	"context"
	"fmt"
	"reflect"
)

type GroupedStream[K, V any] struct {
	s Stream[K, V]
}

// GroupByKey группирует поток по текущему ключу.
//
// Тип ключа должен быть сравнимым (comparable), иначе топология не пройдет валидацию.
func (s Stream[K, V]) GroupByKey() GroupedStream[K, V] {
	requireComparableKey[K](s.t, "GroupByKey")
	return GroupedStream[K, V]{s: s}
}

// Count считает количество сообщений по каждому ключу.
func (g GroupedStream[K, V]) Count() *Stream[K, int64] {
	return statefulNode(g, "count", func(_ K, _ V, n int64, _ bool) int64 { return n + 1 }, identity[int64])
}

// requireComparableKey регистрирует ошибку топологии, если K нельзя использовать
// как ключ map. Состояние хранится по ключу сообщения.
func requireComparableKey[K any](t *Topology, op string) {
	if typ := reflect.TypeFor[K](); !typ.Comparable() {
		t.fail(fmt.Errorf("ktopo: %s: key type %s is not comparable", op, typ))
	}
}

// statefulNode создает вершину с состоянием по ключу сообщения.
//
// update - вычисляет новое состояние по старому (found == false, если ключ встретился впервые)
// output - преобразует состояние в значение, которое уходит дальше
//
// Состояние обновляется до передачи сообщения дальше. Если update паникует,
// состояние не меняется, а сообщение пропускается (панику перехватывает engine).
func statefulNode[K, V, S, O any](
	g GroupedStream[K, V],
	kind string,
	update func(k K, v V, state S, found bool) S,
	output func(S) O,
) *Stream[K, O] {
	states := make(map[any]S)

	n := g.s.t.addNode(kind, func(ctx context.Context, e envelope, emit emitFunc) error {
		k, v := unwrap[K, V](e)

		old, found := states[e.key]
		next := update(k, v, old, found)
		states[e.key] = next

		e.value = output(next)
		return emit(ctx, e)
	}, g.s.n)

	return &Stream[K, O]{t: g.s.t, n: n}
}

func identity[T any](v T) T { return v }
