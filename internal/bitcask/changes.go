package bitcask

const linearChanges = 16

type change[K comparable] struct {
	key K
	op  pendingOp
}

type changes[K comparable] struct {
	list  []change[K]
	index map[K]int
}

func (s *changes[K]) reserve(n int) {
	if s.list != nil || n < 2 {
		return
	}
	s.list = make([]change[K], 0, n)
	if n > linearChanges {
		s.index = make(map[K]int, n)
	}
}

func (s *changes[K]) find(key K) (int, bool) {
	if s.index != nil {
		i, ok := s.index[key]
		return i, ok
	}
	for i := len(s.list) - 1; i >= 0; i-- {
		if s.list[i].key == key {
			return i, true
		}
	}
	return 0, false
}

func (s *changes[K]) get(key K) (pendingOp, bool) {
	if i, ok := s.find(key); ok {
		return s.list[i].op, true
	}
	return pendingOp{}, false
}

func (s *changes[K]) set(key K, op pendingOp) {
	if i, ok := s.find(key); ok {
		s.list[i].op = op
		return
	}
	if s.index == nil && len(s.list) == linearChanges {
		s.index = make(map[K]int, 2*linearChanges)
		for i := range s.list {
			s.index[s.list[i].key] = i
		}
	}
	if s.index != nil {
		s.index[key] = len(s.list)
	}
	s.list = append(s.list, change[K]{key: key, op: op})
}
