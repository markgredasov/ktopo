package ktopo

import (
	"cmp"
	"context"
	"fmt"
	"reflect"
	"time"
)

// Number - числовые типы, для которых определены Sum и Avg
type Number interface {
	~int | ~int8 | ~int16 | ~int32 | ~int64 |
		~uint | ~uint8 | ~uint16 | ~uint32 | ~uint64 | ~uintptr |
		~float32 | ~float64
}

// GroupedStream - поток, сгрупированный по ключу сообщения. К нему применяются агрегирующие операторы:
// Count, Reduce, Aggregate, Sum, Avg, Min, Max. Состояние хранится в памяти процесса и не переживает
// перезапуск приложения.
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

// Reduce свертывает значения по ключу функцией f. Первое значение ключа становится
// начальным значением агрегата, f для него не вызывается. Далее f получает текущее
// значение агрегата и новое значение сообщения
func (g GroupedStream[K, V]) Reduce(f func(acc, v V) V) *Stream[K, V] {
	return reduceNode(g, "reduce", f)
}

// Aggregate - обобщенная агрегация. Для нового ключа начальное значение агрегата
// создается вызовом initial (отдельно для каждого ключа, поэтому изменяемые типы
// вроде слайсов и map не разделяются между ключами), затем для каждого сообщения
// вызывается f, возвращающая новое значение агрегата
func (g GroupedStream[K, V]) Aggregate[A any](initial func() A, f func(k K, v V, acc A) A) *Stream[K, A] {
	return statefulNode(g, "aggregate",
		func(k K, v V, acc A, found bool) A {
			if !found {
				acc = initial()
			}
			return f(k, v, acc)
		}, identity[A],
	)
}

// Sum суммирует значения по ключу
func Sum[K any, V Number](g GroupedStream[K, V]) *Stream[K, V] {
	return reduceNode(g, "sum", func(acc, v V) V { return acc + v })
}

// Avg вычисляет среднее по ключу. Сумма накапливается в float64
func Avg[K any, V Number](g GroupedStream[K, V]) *Stream[K, float64] {
	return statefulNode(g, "avg",
		func(_ K, v V, s avgState, _ bool) avgState {
			return avgState{sum: s.sum + float64(v), count: s.count + 1}
		},
		func(s avgState) float64 { return s.sum / float64(s.count) },
	)
}

// Min находит минимальное значение по ключу
func Min[K any, V cmp.Ordered](g GroupedStream[K, V]) *Stream[K, V] {
	return reduceNode(g, "min", func(acc, v V) V { return min(acc, v) })
}

// Max находит максимальное значение по ключу
func Max[K any, V cmp.Ordered](g GroupedStream[K, V]) *Stream[K, V] {
	return reduceNode(g, "max", func(acc, v V) V { return max(acc, v) })
}

// Distinct удаляет дубликаты по ключу: первое сообщение с ключом пропускается, а все
// последующие с тем же ключом, пришедшие в течение retention, отбрасываются.
//
// Интервал отсчитывается от первого пропущенного сообщения по времени самих сообщений
// (Meta.Timestamp), а не по часам процесса. Когда с момента первого сообщения проходит
// retention, следующее сообщение с этим ключом снова пропускается и начинает новый
// интервал. Устаревшие ключи удаляются из памяти по мере продвижения времени потока
// (максимальной временной метки среди прочитанных сообщений), поэтому очень поздние
// сообщения могут пройти повторно.
//
// retention должен быть положительным, тип ключа - сравнимым (иначе Validate вернет ошибку).
func (s *Stream[K, V]) Distinct(retention time.Duration) *Stream[K, V] {
	requireComparableKey[K](s.t, "Distinct")
	if retention <= 0 {
		s.t.fail(fmt.Errorf("ktopo: Distinct: retention must be positive, got %v", retention))
	}

	seen := newExpiringSet(retention)
	n := s.t.addNode("distinct", func(ctx context.Context, e envelope, emit emitFunc) error {
		if !seen.add(e.key, e.meta.Timestamp) {
			return nil
		}
		return emit(ctx, e)
	}, s.n)

	return &Stream[K, V]{t: s.t, n: n}
}

type avgState struct {
	sum   float64
	count int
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

// reduceNode - общая часть Reduce, Sum, Min и Max
func reduceNode[K, V any](g GroupedStream[K, V], kind string, f func(acc, v V) V) *Stream[K, V] {
	return statefulNode(g, kind,
		func(_ K, v, acc V, found bool) V {
			if !found {
				return v
			}
			return f(acc, v)
		},
		identity[V],
	)
}

func identity[T any](v T) T { return v }
