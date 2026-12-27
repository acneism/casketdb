package bitcask

import (
	"encoding/binary"
	"math/bits"
)

const ListKind Kind = 1

const listPageSize = 16

type listPage struct {
	used  uint16
	slots [listPageSize]memberLocation
}

func ListMember(i int64) string {
	var b [8]byte
	binary.BigEndian.PutUint64(b[:], uint64(i))
	return string(b[:])
}

func listSlot(member string) (uint64, uint64) {
	i := binary.BigEndian.Uint64([]byte(member))
	return i / listPageSize, i % listPageSize
}

func (t *table) lookup(member string) (memberEntry, bool) {
	if t.pages == nil || len(member) != 8 {
		e, ok := t.members[member]
		return e, ok
	}
	id, slot := listSlot(member)
	p := t.pages[id]
	if p == nil || p.used&(1<<slot) == 0 {
		return memberEntry{}, false
	}
	return memberEntry{memberLocation: p.slots[slot]}, true
}

func (t *table) store(member string, e memberEntry) {
	if t.pages == nil || len(member) != 8 {
		t.members[member] = e
		return
	}
	id, slot := listSlot(member)
	p := t.pages[id]
	if p == nil {
		p = new(listPage)
		t.pages[id] = p
	}
	p.used |= 1 << slot
	p.slots[slot] = e.memberLocation
}

func (t *table) removePosition(member string) {
	id, slot := listSlot(member)
	p := t.pages[id]
	p.used &^= 1 << slot
	if p.used == 0 {
		t.pages, t.peak = deleteSparse(t.pages, id, t.peak)
	}
}

func (t *table) entries(yield func(string, memberEntry) bool) {
	for member, e := range t.members {
		if !yield(member, e) {
			return
		}
	}
	for id, p := range t.pages {
		for used := p.used; used != 0; used &= used - 1 {
			slot := bits.TrailingZeros16(used)
			member := ListMember(int64(id*listPageSize + uint64(slot)))
			if !yield(member, memberEntry{memberLocation: p.slots[slot]}) {
				return
			}
		}
	}
}
