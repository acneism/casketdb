package bitcask

import (
	"bytes"
	"slices"
	"sort"
	"strings"
)

type orderedView struct {
	stored  *orderIndex
	changed map[string]pendingOp
	gone    []*orderNode
	ranks   []int
	added   []orderNode
}

func compareOrder(a, b orderNode) int {
	if c := bytes.Compare(a.value, b.value); c != 0 {
		return c
	}
	return strings.Compare(a.member, b.member)
}

func newOrderedView(stored *orderIndex, members map[string]memberEntry, changed map[string]pendingOp, byMember bool) *orderedView {
	v := &orderedView{stored: stored, changed: changed}
	for m, op := range changed {
		if n := members[m].node; n != nil {
			v.gone = append(v.gone, n)
		}
		if !op.deleted {
			if byMember {
				op.value = nil
			}
			v.added = append(v.added, orderNode{member: m, value: bytes.Clone(op.value)})
		}
	}
	slices.SortFunc(v.added, compareOrder)
	slices.SortFunc(v.gone, func(a, b *orderNode) int { return compareOrder(*a, *b) })
	return v
}

func (v *orderedView) length() int {
	return v.stored.length - len(v.gone) + len(v.added)
}

func (v *orderedView) visibleBelow(below func(value []byte, member string) bool) int {
	removed := sort.Search(len(v.gone), func(i int) bool {
		n := v.gone[i]
		return !below(n.value, n.member)
	})
	return v.stored.count(below) - removed
}

func (v *orderedView) count(below func(value []byte, member string) bool) int {
	added := sort.Search(len(v.added), func(i int) bool {
		n := &v.added[i]
		return !below(n.value, n.member)
	})
	return v.visibleBelow(below) + added
}

func (v *orderedView) storedAt(i int) orderCursor {
	if i < 0 {
		return orderCursor{}
	}
	if len(v.gone) != 0 && v.ranks == nil {
		v.ranks = make([]int, len(v.gone))
		for j, n := range v.gone {
			v.ranks[j] = v.stored.count(func(value []byte, member string) bool {
				return orderLess(value, member, n.value, n.member)
			}) - j
		}
	}
	skipped := sort.Search(len(v.ranks), func(j int) bool { return v.ranks[j] > i })
	return v.stored.seek(i + skipped)
}

func (v *orderedView) start(from int, reverse bool) (orderCursor, int) {
	if reverse && from == v.length()-1 {
		return v.stored.seek(v.stored.length - 1), len(v.added) - 1
	}
	if !reverse && from == 0 {
		return v.stored.seek(0), 0
	}
	before := sort.Search(len(v.added), func(i int) bool {
		a := &v.added[i]
		rank := i + v.visibleBelow(func(value []byte, member string) bool {
			return orderLess(value, member, a.value, a.member)
		})
		return rank > from || rank == from && !reverse
	})
	x := v.storedAt(from - before)
	if reverse {
		before--
	}
	return x, before
}

func (v *orderedView) walk(from int, reverse bool, fn func(member string, value []byte) bool) {
	if from < 0 || from >= v.length() {
		return
	}
	cursor, i := v.start(from, reverse)
	for {
		x := cursor.node()
		if x != nil && len(v.gone) != 0 {
			if _, changed := v.changed[x.member]; changed {
				cursor.step(reverse)
				continue
			}
		}
		var y *orderNode
		if i >= 0 && i < len(v.added) {
			y = &v.added[i]
		}
		if x == nil && y == nil {
			return
		}
		if y == nil || x != nil && orderLess(x.value, x.member, y.value, y.member) != reverse {
			if !fn(x.member, x.value) {
				return
			}
			cursor.step(reverse)
		} else {
			if !fn(y.member, y.value) {
				return
			}
			if reverse {
				i--
			} else {
				i++
			}
		}
	}
}
