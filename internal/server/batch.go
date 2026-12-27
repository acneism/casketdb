package server

import (
	"bytes"

	"github.com/acneism/casketdb/internal/bitcask"
	"github.com/acneism/casketdb/internal/resp"
)

type batchFunc func(*bitcask.Tx, []queued) (arrayReply, error)

func planBatch(batch []queued) (bitcask.Scope, batchFunc) {
	first := &batch[0]
	if first.cmd.keys == oneKey && first.cmd.script == nil && len(first.args) >= 2 && sameWrite(batch) {
		scope := bitcask.Keys(string(first.args[1])).Independent()
		switch first.cmd.name {
		case "lpush", "rpush":
			return scope, runListBatch
		case "lpop", "rpop":
			if len(first.args) == 2 {
				return scope, runListBatch
			}
		case "sadd":
			return scope, runSetBatch
		case "spop":
			if len(first.args) == 2 {
				return scope, runSetBatch
			}
		case "zpopmin", "zpopmax":
			if len(first.args) == 2 {
				return scope, runZSetBatch
			}
		case "zadd":
			if len(first.args) == 4 {
				return scope, runZSetBatch
			}
		}
		return scope, runQueue
	}
	nkeys := len(batch)
	mset := first.cmd.name == "mset"
	if first.cmd.keys == pairs {
		nkeys = 0
		for i := range batch {
			mset = mset && batch[i].cmd.name == "mset" && len(batch[i].args)%2 == 1
			if batch[i].cmd.keys == pairs {
				nkeys += len(batch[i].args) / 2
			} else {
				nkeys++
			}
		}
	}
	keys := make([]string, 0, nkeys)
	single := true
	for i := range batch {
		q := &batch[i]
		n := len(keys)
		keys = q.cmd.keys.extract(q.args, keys)
		single = single && len(keys)-n <= 1 && q.cmd.script == nil
	}
	scope := bitcask.Keys(keys...)
	if single {
		scope = scope.Independent()
	}
	if mset {
		return scope, msetBatch(keys)
	}
	return scope, runQueue
}

func msetBatch(keys []string) batchFunc {
	return func(tx *bitcask.Tx, batch []queued) (arrayReply, error) {
		out := make(arrayReply, len(batch))
		k := 0
		for i := range batch {
			args := batch[i].args
			for j := 2; j < len(args); j += 2 {
				tx.Put(keys[k], args[j], 0)
				k++
			}
			out[i] = okReply
		}
		return out, nil
	}
}

func sameWrite(batch []queued) bool {
	first := &batch[0]
	for i := 1; i < len(batch); i++ {
		q := &batch[i]
		if q.cmd.id != first.cmd.id || len(q.args) != len(first.args) || !bytes.Equal(q.args[1], first.args[1]) {
			return false
		}
	}
	return true
}

func runListBatch(tx *bitcask.Tx, batch []queued) (arrayReply, error) {
	name, key := batch[0].cmd.name, batch[0].args[1]
	l, bad, err := openList(tx, key)
	if bad != nil || err != nil {
		return runQueue(tx, batch)
	}
	left := name == "lpush" || name == "lpop"
	if name == "lpop" || name == "rpop" {
		if l.table {
			tx.ReserveMembers(min(len(batch), int(l.len())))
		}
		items, err := l.popN(left, int64(len(batch)))
		return popReplies(items, len(batch)), err
	}
	if l.table {
		tx.ReserveMembers(len(batch))
	}
	out := make(arrayReply, len(batch))
	for i := range batch {
		for _, v := range batch[i].args[2:] {
			l.push(left, v)
		}
		out[i] = intReply(l.len())
	}
	l.store()
	return out, nil
}

func runSetBatch(tx *bitcask.Tx, batch []queued) (arrayReply, error) {
	name, key := batch[0].cmd.name, batch[0].args[1]
	s, bad, err := openSet(tx, key)
	if bad != nil || err != nil {
		return runQueue(tx, batch)
	}
	if s.table {
		tx.ReserveMembers(len(batch))
	}
	if name == "spop" {
		items, _, err := s.random(int64(len(batch)), false)
		if err != nil {
			return nil, err
		}
		for _, m := range items {
			s.del(m)
		}
		s.store()
		return popReplies(items, len(batch)), nil
	}
	out := make(arrayReply, len(batch))
	for i := range batch {
		out[i], err = s.addMembers(batch[i].args[2:])
		if err != nil {
			return nil, err
		}
	}
	s.store()
	return out, nil
}

func runZSetBatch(tx *bitcask.Tx, batch []queued) (arrayReply, error) {
	name, key := batch[0].cmd.name, batch[0].args[1]
	z, bad, err := openZSet(tx, key)
	if bad != nil || err != nil {
		return runQueue(tx, batch)
	}
	if z.table {
		tx.ReserveMembers(len(batch))
	}
	out := make(arrayReply, len(batch))
	if name != "zadd" {
		items, err := z.pop(int64(len(batch)), name == "zpopmax")
		if err != nil {
			return nil, err
		}
		for i := range out {
			if i < len(items) {
				out[i] = &items[i]
			} else {
				out[i] = arrayReply(nil)
			}
		}
		return out, nil
	}
	scores := make([]float64, len(batch))
	for i := range batch {
		var ok bool
		scores[i], ok = parseFloat(batch[i].args[2])
		if !ok {
			return runQueue(tx, batch)
		}
	}
	for i := range batch {
		out[i], err = z.addScores(scores[i:i+1], batch[i].args[3:], zaddOptions{})
		if err != nil {
			return nil, err
		}
	}
	z.store()
	return out, nil
}

func (it *zitem) writeTo(w *resp.Writer) {
	w.Array(2)
	w.BulkString(it.member)
	w.Double(formatScore(keyScore(it.score)))
}

func popReplies(items [][]byte, n int) arrayReply {
	out := make(arrayReply, n)
	for i := range out {
		if i < len(items) {
			out[i] = bulkReply(items[i])
		} else {
			out[i] = nilReply
		}
	}
	return out
}
