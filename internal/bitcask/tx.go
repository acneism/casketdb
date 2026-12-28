package bitcask

import (
	"bytes"
	"cmp"
	"errors"
	"math/bits"
	"math/rand/v2"
	"slices"
)

var ErrNotLocked = errors.New("bitcask: key outside of the transaction scope")

type Scope struct {
	keys        []string
	all         bool
	shardwise   bool
	independent bool
}

func Keys(keys ...string) Scope {
	return Scope{keys: keys}
}

func (s Scope) Independent() Scope {
	s.independent = true
	return s
}

func All() Scope {
	return Scope{all: true}
}

func Shardwise() Scope {
	return Scope{shardwise: true}
}

type pendingOp struct {
	value    []byte
	expireAt int64
	kind     Kind
	deleted  bool
}

func (op pendingOp) gone(now int64) bool {
	return op.deleted || (op.expireAt != 0 && op.expireAt <= now)
}

type proposedOp struct {
	pendingOp
	term uint64
	id   uint64
}

type Version struct {
	exists bool
	fileID uint32
	offset int64
	churn  uint64
}

type Tx struct {
	db          *DB
	writable    bool
	now         int64
	all         bool
	shardwise   bool
	independent bool
	genKind     Kind
	shards      []int
	shardBuf    [4]int
	shardMask   *[numShards / 64]uint64
	pending     changes[string]
	keyHint     int
	term        uint64
	depends     uint64
	err         error

	pendingMembers changes[memberRef]
	genKey         string
	generation     uint64
}

func (db *DB) begin(scope Scope, writable bool) *Tx {
	tx := &Tx{db: db, writable: writable, all: scope.all, shardwise: scope.shardwise && !writable, independent: scope.independent}
	switch {
	case tx.all:
		for i := range db.kd.shards {
			tx.lock(i)
		}
	case tx.shardwise:
	default:
		tx.selectShards(scope.keys)
		tx.keyHint = min(len(scope.keys), 2*len(tx.shards))
		tx.lockShards()
	}
	tx.now = db.nowMs()
	return tx
}

func (tx *Tx) selectShards(keys []string) {
	tx.shards = tx.shardBuf[:0]
	if len(keys) <= len(tx.shardBuf) {
		for _, key := range keys {
			tx.shards = append(tx.shards, shardIndex(key))
		}
		if len(tx.shards) > 1 {
			slices.Sort(tx.shards)
			tx.shards = slices.Compact(tx.shards)
		}
		return
	}
	tx.shardMask = new([numShards / 64]uint64)
	for _, key := range keys {
		i := shardIndex(key)
		tx.shardMask[i/64] |= 1 << (i % 64)
	}
	tx.shards = make([]int, 0, min(len(keys), numShards))
	for word, mask := range tx.shardMask {
		for ; mask != 0; mask &= mask - 1 {
			tx.shards = append(tx.shards, word*64+bits.TrailingZeros64(mask))
		}
	}
}

const lockRounds = 4

func (tx *Tx) lockShards() {
	if tx.writable && len(tx.shards) >= numShards/8 {
		tx.db.wideLocks.Lock()
		defer tx.db.wideLocks.Unlock()
		for _, i := range tx.shards {
			tx.lock(i)
		}
		return
	}
	held := -1
	for range lockRounds {
		failed := -1
		for k, i := range tx.shards {
			if i == held || tx.tryLock(i) {
				continue
			}
			failed = i
			for _, j := range tx.shards[:k] {
				tx.unlock(j)
			}
			if held > i {
				tx.unlock(held)
			}
			break
		}
		if failed < 0 {
			return
		}
		tx.lock(failed)
		held = failed
	}
	tx.unlock(held)
	for _, i := range tx.shards {
		tx.lock(i)
	}
}

func (tx *Tx) tryLock(i int) bool {
	if tx.writable {
		return tx.db.kd.shards[i].mu.TryLock()
	}
	return tx.db.kd.shards[i].mu.TryRLock()
}

func (tx *Tx) lock(i int) {
	if tx.writable {
		tx.db.kd.shards[i].mu.Lock()
	} else {
		tx.db.kd.shards[i].mu.RLock()
	}
}

func (tx *Tx) unlock(i int) {
	if tx.writable {
		tx.db.kd.shards[i].mu.Unlock()
	} else {
		tx.db.kd.shards[i].mu.RUnlock()
	}
}

func (tx *Tx) release() {
	if tx.all {
		for i := range tx.db.kd.shards {
			tx.unlock(i)
		}
		return
	}
	for _, i := range tx.shards {
		tx.unlock(i)
	}
}

func (db *DB) View(scope Scope, fn func(tx *Tx) error) error {
	tx := db.begin(scope, false)
	defer tx.release()
	if db.closed.Load() {
		return ErrClosed
	}
	if err := fn(tx); err != nil {
		return err
	}
	return tx.err
}

func (db *DB) Update(scope Scope, fn func(tx *Tx) error) error {
	waits, err := db.update(scope, fn)
	if err != nil || len(waits) == 0 {
		return err
	}
	return db.await(waits)
}

type Op struct {
	Key      string
	Value    []byte
	ExpireAt int64
	Kind     Kind
	Delete   bool
	Member   string
	IsMember bool
}

func (db *DB) Propose(scope Scope, term uint64, fn func(tx *Tx) error, publish func(ops []Op) (uint64, error)) (uint64, error) {
	tx := db.begin(scope, true)
	defer tx.release()
	tx.term = term
	if err := db.stateErr(); err != nil {
		return 0, err
	}
	if err := fn(tx); err != nil {
		return tx.depends, err
	}
	if tx.err != nil || len(tx.pending.list) == 0 {
		return tx.depends, tx.err
	}
	if err := tx.filterMembers(); err != nil {
		return tx.depends, err
	}
	id, err := publish(tx.ops())
	if err != nil {
		return tx.depends, err
	}
	for _, c := range tx.pending.list {
		s := db.kd.shard(c.key)
		if s.proposed == nil {
			s.proposed = make(map[string]proposedOp)
		}
		s.proposed[c.key] = proposedOp{pendingOp: c.op, term: term, id: id}
	}
	for _, c := range tx.pendingMembers.list {
		s := db.kd.shard(c.key.key)
		if s.proposedMembers == nil {
			s.proposedMembers = make(map[memberRef]proposedOp)
		}
		s.proposedMembers[c.key] = proposedOp{pendingOp: c.op, term: term, id: id}
	}
	return id, nil
}

func (db *DB) DropProposed() {
	for i := range db.kd.shards {
		s := &db.kd.shards[i]
		s.mu.Lock()
		s.proposed, s.proposedMembers = nil, nil
		s.mu.Unlock()
	}
}

func (db *DB) update(scope Scope, fn func(tx *Tx) error) ([]waitPoint, error) {
	tx := db.begin(scope, true)
	defer tx.release()
	if err := db.stateErr(); err != nil {
		return nil, err
	}
	if err := fn(tx); err != nil {
		return nil, err
	}
	if tx.err != nil {
		return nil, tx.err
	}
	waits, err := tx.commit()
	if fn := db.onWrite.Load(); fn != nil && err == nil {
		for _, c := range tx.pending.list {
			(*fn)(c.key)
		}
	}
	return waits, err
}

func (db *DB) WatchWrites(fn func(key string)) {
	db.onWrite.Store(&fn)
}

func (db *DB) Apply(ops []Op, upTo uint64) error {
	keys := make([]string, len(ops))
	members := 0
	for i, op := range ops {
		keys[i] = op.Key
		if op.IsMember {
			members++
		}
	}
	_, err := db.update(Keys(keys...), func(tx *Tx) error {
		tx.keyHint = min(len(ops)-members, 8*len(tx.shards))
		tx.ReserveMembers(members)
		if db.opts.DeferExpiry {
			tx.now = db.retentionTime()
		}
		for _, op := range ops {
			switch {
			case op.IsMember && op.Delete:
				tx.DeleteMember(op.Key, op.Member)
			case op.IsMember:
				tx.PutMember(op.Key, op.Member, op.Value)
			case op.Delete:
				tx.Delete(op.Key)
			default:
				tx.PutKind(op.Key, op.Kind, op.Value, op.ExpireAt)
			}
			if upTo == 0 {
				continue
			}
			s := db.kd.shard(op.Key)
			if !op.IsMember {
				if p, ok := s.proposed[op.Key]; ok && p.id <= upTo {
					delete(s.proposed, op.Key)
				}
				continue
			}
			if len(s.proposedMembers) == 0 {
				continue
			}
			gen, _, err := tx.gen(op.Key)
			if err != nil {
				return err
			}
			r := memberRef{op.Key, gen, op.Member}
			if p, ok := s.proposedMembers[r]; ok && p.id <= upTo {
				delete(s.proposedMembers, r)
			}
		}
		return nil
	})
	return err
}

func (db *DB) Dump(fn func(op Op) error) error {
	now := db.retentionTime()
	for i := range db.kd.shards {
		s := &db.kd.shards[i]
		g := db.groupOfShard(i)
		var ops []Op
		s.mu.RLock()
		for key, e := range s.m {
			if e.expired(now) {
				continue
			}
			v, kind, err := g.readEntry(s, key, e)
			if err != nil {
				s.mu.RUnlock()
				return err
			}
			ops = append(ops, Op{Key: key, Value: v, ExpireAt: e.expireAt, Kind: kind})
			gen, ok := tableGen(kind, v)
			if t := s.tables[key]; !ok || t == nil || t.gen != gen {
				continue
			}
			for member, me := range s.tables[key].entries {
				r := memberRef{key, gen, member}
				mv, err := g.readMember(s, r, me.location())
				if err != nil {
					s.mu.RUnlock()
					return err
				}
				ops = append(ops, Op{Key: key, Member: member, IsMember: true, Value: mv})
			}
		}
		s.mu.RUnlock()
		for _, op := range ops {
			if err := fn(op); err != nil {
				return err
			}
		}
	}
	return nil
}

func (db *DB) CopyTo(to *DB, batch int) error {
	ops := make([]Op, 0, batch)
	err := db.Dump(func(op Op) error {
		if ops = append(ops, op); len(ops) < batch {
			return nil
		}
		err := to.Apply(ops, 0)
		ops = ops[:0]
		return err
	})
	if err == nil {
		err = to.Apply(ops, 0)
	}
	if err == nil {
		err = to.SetSystem(db.System())
	}
	return err
}

func (tx *Tx) ops() []Op {
	ops := make([]Op, 0, len(tx.pending.list)+len(tx.pendingMembers.list))
	for _, c := range tx.pending.list {
		p := c.op
		ops = append(ops, Op{Key: c.key, Value: p.value, ExpireAt: p.expireAt, Kind: p.kind, Delete: p.deleted})
	}
	for _, c := range tx.pendingMembers.list {
		r := c.key
		ops = append(ops, Op{Key: r.key, Member: r.member, IsMember: true, Value: c.op.value, Delete: c.op.deleted})
	}
	return ops
}

func (tx *Tx) filterMembers() error {
	list := tx.pendingMembers.list
	var key string
	var gen uint64
	var ok bool
	live := 0
	for i := range list {
		r := list[i].key
		if i == 0 || key != r.key {
			key = r.key
			var err error
			gen, ok, err = tx.gen(key)
			if err != nil {
				return err
			}
		}
		if ok && gen == r.gen {
			if i != live {
				list[live] = list[i]
			}
			live++
		}
	}
	clear(list[live:])
	tx.pendingMembers = changes[memberRef]{list: list[:live]}
	return nil
}

func (tx *Tx) gen(key string) (uint64, bool, error) {
	if tx.generation != 0 && tx.genKey == key {
		return tx.generation, true, nil
	}
	v, kind, ok, err := tx.GetKind(key)
	if err != nil || !ok {
		return 0, false, err
	}
	gen, ok := tableGen(kind, v)
	if ok {
		tx.genKey, tx.generation, tx.genKind = key, gen, kind
	}
	return gen, ok, nil
}

func (tx *Tx) GetMember(key, member string) ([]byte, bool, error) {
	return tx.getMember(key, member, false)
}

func (tx *Tx) IndexedValue(key, member string) ([]byte, bool, error) {
	return tx.getMember(key, member, true)
}

func (tx *Tx) getMember(key, member string, indexed bool) ([]byte, bool, error) {
	gen, ok, err := tx.gen(key)
	if err != nil || !ok {
		return nil, false, err
	}
	i, s := tx.shardFor(key)
	if s == nil {
		return nil, false, ErrNotLocked
	}
	return tx.readMember(i, s, memberRef{key, gen, member}, indexed)
}

func (tx *Tx) HasMember(key, member string) (bool, error) {
	gen, ok, err := tx.gen(key)
	if err != nil || !ok {
		return false, err
	}
	_, s := tx.shardFor(key)
	if s == nil {
		return false, ErrNotLocked
	}
	_, _, found := tx.lookupMember(s, memberRef{key, gen, member})
	return found, nil
}

func (tx *Tx) lookupMember(s *shard, r memberRef) (pendingOp, memberEntry, bool) {
	if op, ok := tx.memberChange(s, r); ok {
		return op, memberEntry{}, !op.deleted
	}
	e, ok := s.member(r)
	return pendingOp{}, e, ok
}

func (tx *Tx) memberChange(s *shard, r memberRef) (pendingOp, bool) {
	if op, ok := tx.pendingMembers.get(r); ok {
		return op, true
	}
	if tx.term != 0 {
		if op, ok := s.proposedMembers[r]; ok && op.term == tx.term {
			tx.depends = max(tx.depends, op.id)
			return op.pendingOp, true
		}
	}
	return pendingOp{}, false
}

func (tx *Tx) readMember(i int, s *shard, r memberRef, indexed bool) ([]byte, bool, error) {
	op, e, ok := tx.lookupMember(s, r)
	switch {
	case !ok:
		return nil, false, nil
	case e == memberEntry{}:
		return op.value, true, nil
	case indexed && e.node != nil && !s.tables[r.key].byMember:
		return bytes.Clone(e.node.value), true, nil
	}
	v, err := tx.db.groupOfShard(i).readMember(s, r, e.location())
	return v, err == nil, err
}

func (tx *Tx) PutMember(key, member string, value []byte) {
	if !tx.writable {
		tx.err = ErrReadOnly
		return
	}
	if uint64(len(value)) > maxFieldSize {
		tx.err = ErrTooLarge
		return
	}
	gen, ok, err := tx.gen(key)
	switch {
	case err != nil:
		tx.err = err
	case !ok:
		tx.err = ErrNotTable
	default:
		tx.pendingMembers.set(memberRef{key, gen, member}, pendingOp{value: value, kind: tx.genKind})
	}
}

func (tx *Tx) DeleteMember(key, member string) bool {
	if !tx.writable {
		tx.err = ErrReadOnly
		return false
	}
	gen, ok, err := tx.gen(key)
	if err != nil || !ok {
		tx.err = cmp.Or(tx.err, err)
		return false
	}
	_, s := tx.shardFor(key)
	if s == nil {
		return false
	}
	r := memberRef{key, gen, member}
	if _, _, found := tx.lookupMember(s, r); !found {
		return false
	}
	tx.pendingMembers.set(r, pendingOp{deleted: true})
	return true
}

func (tx *Tx) Members(key string, values bool, fn func(member string, value []byte) bool) error {
	gen, ok, err := tx.gen(key)
	if err != nil || !ok {
		return err
	}
	i, s := tx.shardFor(key)
	if s == nil {
		return ErrNotLocked
	}
	extra := tx.extraMembers(s, key, gen)
	visit := func(member string) (bool, error) {
		r := memberRef{key, gen, member}
		if !values {
			_, _, found := tx.lookupMember(s, r)
			return !found || fn(member, nil), nil
		}
		v, found, err := tx.readMember(i, s, r, false)
		if err != nil || !found {
			return err == nil, err
		}
		return fn(member, v), nil
	}
	if t := s.tables[key]; t != nil && t.gen == gen {
		for member := range t.entries {
			delete(extra, member)
			if more, err := visit(member); err != nil || !more {
				return err
			}
		}
	}
	for member := range extra {
		if more, err := visit(member); err != nil || !more {
			return err
		}
	}
	return nil
}

func (tx *Tx) extraMembers(s *shard, key string, gen uint64) map[string]bool {
	extra := make(map[string]bool)
	for _, c := range tx.pendingMembers.list {
		r := c.key
		if r.key == key && r.gen == gen {
			extra[r.member] = true
		}
	}
	if tx.term != 0 {
		for r, op := range s.proposedMembers {
			if r.key == key && r.gen == gen && op.term == tx.term {
				extra[r.member] = true
			}
		}
	}
	return extra
}

const randomSpan = 16

func (tx *Tx) RandomMember(key string, values bool, skip func(member string) bool) (string, []byte, bool, error) {
	gen, ok, err := tx.gen(key)
	if err != nil || !ok {
		return "", nil, false, err
	}
	i, s := tx.shardFor(key)
	if s == nil {
		return "", nil, false, ErrNotLocked
	}
	t := s.tables[key]
	var member string
	var found bool
	if t != nil && t.gen == gen && t.pages != nil && len(t.members) != 0 {
		n := 0
		err := tx.Members(key, false, func(m string, _ []byte) bool {
			if skip == nil || !skip(m) {
				n++
				if rand.IntN(n) == 0 {
					member = m
				}
			}
			return true
		})
		if err != nil {
			return "", nil, false, err
		}
		found = n != 0
	} else {
		member, found = tx.pickMember(s, t, key, gen, skip)
	}
	if !found || !values {
		return member, nil, found, nil
	}
	v, found, err := tx.readMember(i, s, memberRef{key, gen, member}, false)
	return member, v, found, err
}

func (tx *Tx) pickMember(s *shard, t *table, key string, gen uint64, skip func(string) bool) (string, bool) {
	stored := t != nil && t.gen == gen
	if stored && t.pages == nil && len(t.members) >= randomSpan && tx.term == 0 && len(tx.pendingMembers.list) == 0 {
		index := rand.IntN(randomSpan)
		for member := range t.members {
			if index == 0 {
				if skip == nil || !skip(member) {
					return member, true
				}
				break
			}
			index--
		}
	}
	var candidates [randomSpan]string
	picks := candidates[:0]
	index := rand.IntN(randomSpan)
	if stored {
		for member := range t.entries {
			if skip != nil && skip(member) {
				continue
			}
			if len(tx.pendingMembers.list) != 0 || tx.term != 0 {
				if op, ok := tx.memberChange(s, memberRef{key, gen, member}); ok && op.deleted {
					continue
				}
			}
			picks = append(picks, member)
			if len(picks) > index {
				break
			}
		}
	}
	if len(picks) == 0 {
		for member := range tx.extraMembers(s, key, gen) {
			if skip != nil && skip(member) {
				continue
			}
			if op, ok := tx.memberChange(s, memberRef{key, gen, member}); ok && !op.deleted {
				picks = append(picks, member)
			}
		}
		if len(picks) == 0 {
			return "", false
		}
		index = rand.IntN(len(picks))
	} else if index >= len(picks) {
		index = rand.IntN(len(picks))
	}
	return picks[index], true
}

func (tx *Tx) orderedMembers(key string) (*orderedView, error) {
	v, kind, ok, err := tx.GetKind(key)
	if err != nil || !ok {
		return nil, err
	}
	gen, ok := tableGen(kind, v)
	if !ok {
		return nil, nil
	}
	byMember := kind&ByMember != 0
	_, s := tx.shardFor(key)
	if s == nil {
		return nil, ErrNotLocked
	}
	changed := make(map[string]pendingOp)
	if tx.term != 0 {
		for r, op := range s.proposedMembers {
			if r.key == key && r.gen == gen && op.term == tx.term {
				changed[r.member] = op.pendingOp
				tx.depends = max(tx.depends, op.id)
			}
		}
	}
	for _, c := range tx.pendingMembers.list {
		r := c.key
		if r.key == key && r.gen == gen {
			changed[r.member] = c.op
		}
	}
	t := s.tables[key]
	switch {
	case t == nil || t.gen != gen:
		return newOrderedView(new(orderIndex), nil, changed, byMember), nil
	case t.order != nil:
		return newOrderedView(t.order, t.members, changed, byMember), nil
	}
	index := new(orderIndex)
	err = tx.Members(key, !byMember, func(member string, value []byte) bool {
		index.insert(value, member)
		return true
	})
	return newOrderedView(index, nil, nil, byMember), err
}

func (tx *Tx) MemberCount(key string, below func(value []byte, member string) bool) (int, error) {
	v, err := tx.orderedMembers(key)
	if err != nil || v == nil {
		return 0, err
	}
	return v.count(below), nil
}

func (tx *Tx) MemberRange(key string, from int, reverse bool, fn func(member string, value []byte) bool) error {
	v, err := tx.orderedMembers(key)
	if err != nil || v == nil {
		return err
	}
	v.walk(from, reverse, fn)
	return nil
}

func (tx *Tx) ReserveMembers(n int) {
	tx.pendingMembers.reserve(min(n, 1024))
}

func (tx *Tx) Now() int64 {
	return tx.now
}

func (tx *Tx) shardFor(key string) (int, *shard) {
	i := shardIndex(key)
	if !tx.all && !tx.holdsShard(i) {
		tx.err = ErrNotLocked
		return i, nil
	}
	return i, &tx.db.kd.shards[i]
}

func (tx *Tx) holdsShard(i int) bool {
	if tx.shardMask != nil {
		return tx.shardMask[i/64]&(1<<(i%64)) != 0
	}
	return slices.Contains(tx.shards, i)
}

func (db *DB) GetString(key string) ([]byte, bool, error) {
	i := shardIndex(key)
	s := &db.kd.shards[i]
	s.mu.RLock()
	defer s.mu.RUnlock()
	if db.closed.Load() {
		return nil, false, ErrClosed
	}
	return stringValue(db.readStored(i, s, key, db.nowMs()))
}

func (tx *Tx) Get(key string) ([]byte, bool, error) {
	return stringValue(tx.GetKind(key))
}

func stringValue(v []byte, kind Kind, ok bool, err error) ([]byte, bool, error) {
	if ok && kind != 0 {
		return nil, false, ErrWrongKind
	}
	return v, ok, err
}

func (tx *Tx) GetKind(key string) ([]byte, Kind, bool, error) {
	if op, ok := tx.pending.get(key); ok {
		if op.deleted {
			return nil, 0, false, nil
		}
		return op.value, op.kind, true, nil
	}
	i, s := tx.shardFor(key)
	if s == nil {
		return nil, 0, false, ErrNotLocked
	}
	return tx.read(i, s, key)
}

func (tx *Tx) read(i int, s *shard, key string) ([]byte, Kind, bool, error) {
	if op, ok := tx.proposed(s, key); ok {
		if op.gone(tx.now) {
			return nil, 0, false, nil
		}
		return op.value, op.kind, true, nil
	}
	return tx.db.readStored(i, s, key, tx.now)
}

func (db *DB) readStored(i int, s *shard, key string, now int64) ([]byte, Kind, bool, error) {
	e, ok := s.m[key]
	if !ok || e.expired(now) {
		return nil, 0, false, nil
	}
	v, kind, err := db.groupOfShard(i).readEntry(s, key, e)
	if err != nil {
		return nil, 0, false, err
	}
	return v, kind, true, nil
}

func (tx *Tx) ExpireAt(key string) (int64, bool) {
	if op, ok := tx.pending.get(key); ok {
		if op.deleted {
			return 0, false
		}
		return op.expireAt, true
	}
	_, s := tx.shardFor(key)
	if s == nil {
		return 0, false
	}
	return tx.stored(s, key)
}

func (tx *Tx) stored(s *shard, key string) (int64, bool) {
	if op, ok := tx.proposed(s, key); ok {
		if op.gone(tx.now) {
			return 0, false
		}
		return op.expireAt, true
	}
	e, ok := s.m[key]
	if !ok || e.expired(tx.now) {
		return 0, false
	}
	return e.expireAt, true
}

func (tx *Tx) proposed(s *shard, key string) (proposedOp, bool) {
	if tx.term == 0 {
		return proposedOp{}, false
	}
	op, ok := s.proposed[key]
	if !ok || op.term != tx.term {
		return proposedOp{}, false
	}
	tx.depends = max(tx.depends, op.id)
	return op, true
}

func (tx *Tx) Exists(key string) bool {
	_, ok := tx.ExpireAt(key)
	return ok
}

func (tx *Tx) Version(key string) Version {
	_, s := tx.shardFor(key)
	if s == nil {
		return Version{}
	}
	if op, ok := tx.proposed(s, key); ok {
		return Version{exists: !op.gone(tx.now), offset: int64(op.id)}
	}
	e, ok := s.m[key]
	if !ok || e.expired(tx.now) {
		return Version{churn: s.churn}
	}
	return Version{exists: true, fileID: e.fileID, offset: e.offset}
}

func (tx *Tx) Err() error { return tx.err }

func (tx *Tx) global() bool {
	if tx.all || tx.shardwise {
		return true
	}
	tx.err = ErrNotLocked
	return false
}

func (tx *Tx) readShard(i int, fn func(s *shard)) {
	s := &tx.db.kd.shards[i]
	if tx.shardwise {
		s.mu.RLock()
		defer s.mu.RUnlock()
	}
	fn(s)
}

func (tx *Tx) countChange(s *shard, key string, visible bool) int {
	e, stored := s.m[key]
	if tx.db.opts.DeferExpiry && e.expired(tx.now) {
		stored = false
	}
	if visible == stored {
		return 0
	}
	if visible {
		return 1
	}
	return -1
}

func (tx *Tx) Len() int {
	if !tx.global() {
		return 0
	}
	n := 0
	for i := range tx.db.kd.shards {
		tx.readShard(i, func(s *shard) {
			n += s.count
			if tx.db.opts.DeferExpiry && s.ttl != 0 {
				for _, e := range s.m {
					if e.expired(tx.now) {
						n--
					}
				}
			}
			if tx.term != 0 {
				for key, op := range s.proposed {
					if _, shadowed := tx.pending.find(key); !shadowed && op.term == tx.term {
						tx.depends = max(tx.depends, op.id)
						n += tx.countChange(s, key, !op.gone(tx.now))
					}
				}
			}
		})
	}
	for _, c := range tx.pending.list {
		n += tx.countChange(tx.db.kd.shard(c.key), c.key, !c.op.deleted)
	}
	return n
}

func (tx *Tx) ofKind(i int, s *shard, key string, kind func(Kind) bool) bool {
	if kind == nil {
		return true
	}
	if op, ok := tx.pending.get(key); ok {
		return kind(op.kind)
	}
	_, k, ok, err := tx.read(i, s, key)
	return ok && err == nil && kind(k)
}

func (tx *Tx) Scan(cursor uint64, count int, match func(string) bool, kind func(Kind) bool) (uint64, []string) {
	if !tx.global() {
		return 0, nil
	}
	if count <= 0 {
		count = 10
	}
	var keys []string
	examined := 0
	i := cursor
	for ; i < numShards && examined < count; i++ {
		tx.readShard(int(i), func(s *shard) {
			for key := range s.m {
				examined++
				visible := false
				if op, ok := tx.pending.get(key); ok {
					visible = !op.deleted
				} else {
					_, visible = tx.stored(s, key)
				}
				if visible && (match == nil || match(key)) && tx.ofKind(int(i), s, key, kind) {
					keys = append(keys, key)
				}
			}
			if tx.term != 0 {
				for key, op := range s.proposed {
					_, stored := s.m[key]
					_, shadowed := tx.pending.find(key)
					if stored || shadowed || op.term != tx.term {
						continue
					}
					examined++
					tx.depends = max(tx.depends, op.id)
					if !op.gone(tx.now) && (match == nil || match(key)) && (kind == nil || kind(op.kind)) {
						keys = append(keys, key)
					}
				}
			}
			for _, c := range tx.pending.list {
				key := c.key
				if shardIndex(key) != int(i) || c.op.deleted {
					continue
				}
				if _, ok := s.m[key]; !ok && (match == nil || match(key)) && tx.ofKind(int(i), s, key, kind) {
					keys = append(keys, key)
				}
			}
		})
	}
	if i >= numShards {
		return 0, keys
	}
	return i, keys
}

func (tx *Tx) Put(key string, value []byte, expireAt int64) {
	tx.PutKind(key, 0, value, expireAt)
}

func (tx *Tx) PutKind(key string, kind Kind, value []byte, expireAt int64) {
	if !tx.writable {
		tx.err = ErrReadOnly
		return
	}
	if uint64(len(key)) > maxFieldSize || uint64(storedSize(kind, value)) > maxFieldSize {
		tx.err = ErrTooLarge
		return
	}
	if _, s := tx.shardFor(key); s == nil {
		return
	}
	if expireAt != 0 && expireAt <= tx.now {
		tx.Delete(key)
		return
	}
	tx.stage(key, pendingOp{value: value, expireAt: expireAt, kind: kind})
}

func (tx *Tx) Delete(key string) bool {
	if !tx.writable {
		tx.err = ErrReadOnly
		return false
	}
	if !tx.Exists(key) {
		return false
	}
	tx.stage(key, pendingOp{deleted: true})
	return true
}

func (tx *Tx) stage(key string, op pendingOp) {
	if tx.genKey == key {
		tx.generation = 0
	}
	tx.pending.reserve(tx.keyHint)
	tx.pending.set(key, op)
}

type batchRecord struct {
	index  int
	offset int64
}

type groupBatch struct {
	g       *logGroup
	b       *pendingBatch
	keys    []batchRecord
	members []batchRecord
	size    int64
	refs    int
}

func (gb *groupBatch) record(index int, size int64, deleted bool) batchRecord {
	gb.size += size
	if !deleted {
		gb.refs++
	}
	return batchRecord{index: index}
}

func (tx *Tx) commit() ([]waitPoint, error) {
	if err := tx.filterMembers(); err != nil {
		return nil, err
	}
	db := tx.db
	var parts []*groupBatch
	part := func(key string) *groupBatch {
		g := db.groupOfKey(key)
		for _, p := range parts {
			if p.g == g {
				return p
			}
		}
		gb := &groupBatch{g: g}
		if n := len(tx.pending.list); n > len(db.groups) {
			gb.keys = make([]batchRecord, 0, n/len(db.groups))
		}
		parts = append(parts, gb)
		return gb
	}
	for i, c := range tx.pending.list {
		key := c.key
		if c.op.deleted {
			s := db.kd.shard(key)
			e, ok := s.m[key]
			if !ok {
				continue
			}
			if e.expired(tx.now) {
				s.remove(key)
				continue
			}
		}
		gb := part(key)
		size := recordSize(len(key), storedSize(c.op.kind, c.op.value))
		gb.keys = append(gb.keys, gb.record(i, size, c.op.deleted))
	}
	for i, c := range tx.pendingMembers.list {
		r := c.key
		if c.op.deleted {
			if _, stored := db.kd.shard(r.key).member(r); !stored {
				continue
			}
		}
		gb := part(r.key)
		if gb.members == nil && len(tx.shards) == 1 {
			gb.members = make([]batchRecord, 0, len(tx.pendingMembers.list))
		}
		size := recordSize(r.keyLen(), len(c.op.value))
		gb.members = append(gb.members, gb.record(i, size, c.op.deleted))
	}
	if len(parts) == 0 {
		return nil, nil
	}
	cross := len(parts) > 1 && !tx.independent
	var txid uint64
	if cross {
		txid = db.nextTxID()
	}
	for _, gb := range parts {
		gb.encode(tx, cross, txid, uint32(len(parts)))
	}
	if cross {
		db.txGate.RLock()
		defer db.txGate.RUnlock()
	}
	for _, gb := range parts {
		if err := gb.g.reserve(gb.b); err != nil {
			return nil, err
		}
	}
	waits := make([]waitPoint, len(parts))
	for i, gb := range parts {
		waits[i] = waitPoint{g: gb.g, seq: gb.b.seq}
	}
	if cross {
		if err := db.await(waits); err != nil {
			return nil, err
		}
		marker := appendControl(nil, flagTxCommit, txid)
		for i, gb := range parts {
			c := &pendingBatch{buf: marker}
			if err := gb.g.reserve(c); err != nil {
				return nil, err
			}
			waits[i].seq = c.seq
		}
		if err := db.await(waits); err != nil {
			return nil, err
		}
		waits = nil
	}
	for _, gb := range parts {
		gb.apply(tx)
	}
	return waits, nil
}

func (gb *groupBatch) encode(tx *Tx, cross bool, txid uint64, parts uint32) {
	size := gb.size
	if cross {
		size += recordSize(0, txHeaderSize)
	}
	b := &pendingBatch{buf: make([]byte, 0, size)}
	if cross {
		b.buf = appendTxHeader(b.buf, txid, parts)
	} else {
		b.refs = make([]overlayRef, 0, gb.refs)
	}
	last := len(gb.keys) + len(gb.members) - 1
	for i, rec := range gb.keys {
		c := &tx.pending.list[rec.index]
		key, op := c.key, c.op
		var flags byte
		if op.deleted {
			flags |= flagTombstone
		} else if !cross {
			b.refs = append(b.refs, overlayRef{key: key, offset: int64(len(b.buf))})
		}
		if i < last {
			flags |= flagMore
		}
		gb.keys[i].offset = int64(len(b.buf))
		b.buf = appendRecord(b.buf, flags, op.expireAt, key, op.kind, op.value)
	}
	for j, rec := range gb.members {
		c := &tx.pendingMembers.list[rec.index]
		r, op := c.key, c.op
		var flags byte
		if op.deleted {
			flags |= flagTombstone
		} else if !cross {
			b.refs = append(b.refs, overlayRef{key: r.key, offset: int64(len(b.buf)), member: &c.key})
		}
		if len(gb.keys)+j < last {
			flags |= flagMore
		}
		gb.members[j].offset = int64(len(b.buf))
		b.buf = appendMemberRecord(b.buf, flags, r, op.value)
	}
	gb.b = b
}

func (gb *groupBatch) apply(tx *Tx) {
	b := gb.b
	written := b.df.written.Load() >= b.end()
	for _, rec := range gb.keys {
		c := &tx.pending.list[rec.index]
		key, op := c.key, c.op
		s := tx.db.kd.shard(key)
		if op.deleted {
			if tx.db.opts.DeferExpiry && s.m[key].expired(tx.db.nowMs()) {
				tx.db.expiredKeys.Add(1)
			}
			s.remove(key)
			continue
		}
		off := b.off + rec.offset
		stored := storedSize(op.kind, op.value)
		s.set(key, entry{fileID: b.df.id, offset: off, valueSize: uint32(stored), expireAt: op.expireAt})
		if gen, ok := tableGen(op.kind, op.value); ok {
			s.ensureTable(key, gen, op.kind)
		} else {
			s.dropTable(key)
		}
		if written {
			continue
		}
		end := rec.offset + headerSize + int64(len(key)+stored)
		start := end - int64(len(op.value))
		s.addOverlay(key, overlayEntry{fileID: b.df.id, kind: op.kind, offset: off, value: b.buf[start:end:end]})
		if b.df.written.Load() >= b.end() {
			s.dropOverlay(key, b.df.id, off)
		}
	}
	for _, rec := range gb.members {
		c := &tx.pendingMembers.list[rec.index]
		r, op := c.key, c.op
		s := tx.db.kd.shard(r.key)
		if op.deleted {
			s.removeMember(r)
			continue
		}
		off := b.off + rec.offset
		s.setMember(r, entry{fileID: b.df.id, offset: off, valueSize: uint32(len(op.value))}, op.kind, op.value)
		if written {
			continue
		}
		end := rec.offset + recordSize(r.keyLen(), len(op.value))
		start := end - int64(len(op.value))
		s.addMemberOverlay(r, overlayEntry{fileID: b.df.id, offset: off, value: b.buf[start:end:end]})
		if b.df.written.Load() >= b.end() {
			s.dropMemberOverlay(r, b.df.id, off)
		}
	}
}
