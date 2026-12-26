package ktopo

import (
	"slices"
	"time"
)

// expiringSet - множество ключей с ограниченным временем жизни. Используется Distinct.
// Время берется из временных меток сообщений, поэтому поведение детерминировано.
// Не потокобезопасно: engine обрабатывает сообщения в одной горутине.
type expiringSet struct {
	retention  time.Duration
	first      map[any]time.Time // ключ -> время первого сообщения в текущем интервале
	queue      []expiry          // записи в порядке добавления, голова - queue[head]
	head       int
	streamTime time.Time // максимальная временная метка среди прочитанных сообщений
}

type expiry struct {
	key any
	at  time.Time
}

func newExpiringSet(retention time.Duration) *expiringSet {
	return &expiringSet{retention: retention, first: make(map[any]time.Time)}
}

// add возвращает true, если сообщение нужно пропустить дальше: ключ встретился впервые
// или предыдущий интервал для него закончился. Для дубликата возвращает false.
func (s *expiringSet) add(key any, ts time.Time) bool {
	if ts.After(s.streamTime) {
		s.streamTime = ts
	}
	s.evict()

	if first, ok := s.first[key]; ok && ts.Sub(first) < s.retention {
		return false
	}

	s.first[key] = ts
	s.queue = append(s.queue, expiry{key: key, at: ts})
	return true
}

// evict удаляет ключи, интервал которых закончился по времени потока
func (s *expiringSet) evict() {
	for s.head < len(s.queue) {
		e := s.queue[s.head]
		if s.streamTime.Sub(e.at) < s.retention {
			break
		}

		// Ключ мог быть заново добавлен с более новой меткой: такую запись не трогаем.
		if at, ok := s.first[e.key]; ok && at.Equal(e.at) {
			delete(s.first, e.key)
		}
		s.head++
	}

	// Периодически сдвигаем очередь, чтобы обработанная часть не занимала память.
	if s.head > 0 && s.head*2 >= len(s.queue) {
		s.queue = slices.Delete(s.queue, 0, s.head)
		s.head = 0
	}
}
