package bitcask

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"
)

type modelItem struct {
	value  []byte
	member string
}

func compareItems(a, b modelItem) int {
	if c := bytes.Compare(a.value, b.value); c != 0 {
		return c
	}
	return strings.Compare(a.member, b.member)
}

func TestOrderIndexModel(t *testing.T) {
	rng := rand.New(rand.NewPCG(7, 8))
	sl := new(orderIndex)
	var model []modelItem
	for step := range 20000 {
		item := modelItem{value: []byte{byte(rng.IntN(16))}, member: fmt.Sprint(rng.IntN(300))}
		i, found := slices.BinarySearchFunc(model, item, compareItems)
		if rng.IntN(3) == 0 {
			sl.delete(item.value, item.member)
			if found {
				model = slices.Delete(model, i, i+1)
			}
		} else if !found {
			sl.insert(item.value, item.member)
			model = slices.Insert(model, i, item)
		}
		if step%500 != 0 {
			continue
		}
		if sl.length != len(model) {
			t.Fatalf("step %d: length %d, model %d", step, sl.length, len(model))
		}
		for i, want := range model {
			if n := sl.seek(i).node(); n == nil || !bytes.Equal(n.value, want.value) || n.member != want.member {
				t.Fatalf("step %d: at(%d) = %+v, want %+v", step, i, n, want)
			}
		}
		back := sl.seek(sl.length - 1)
		for i := len(model) - 1; i >= 0; i-- {
			if x := back.node(); x == nil || x.member != model[i].member {
				t.Fatalf("step %d: backward walk at %d = %v, want %s", step, i, x, model[i].member)
			}
			back.step(true)
		}
		if back.node() != nil {
			t.Fatal("walk past first member")
		}
		pivot := []byte{byte(rng.IntN(16))}
		want, _ := slices.BinarySearchFunc(model, modelItem{value: pivot}, compareItems)
		if got := sl.count(func(v []byte, _ string) bool { return bytes.Compare(v, pivot) < 0 }); got != want {
			t.Fatalf("step %d: count below %v = %d, want %d", step, pivot, got, want)
		}
	}
	if sl.seek(-1).node() != nil || sl.seek(len(model)).node() != nil {
		t.Fatal("at outside the list returned a node")
	}
}

func TestOrderIndexSharedPrefixes(t *testing.T) {
	values := []string{"", "\x00", "a", "a\x00", "a\x00\x00", "abcdefgh", "abcdefgh\x00", "abcdefghi", "abcdefghi\x00", "abcdefgj", "\xff"}
	sl := new(orderIndex)
	for i := len(values) - 1; i >= 0; i-- {
		value := []byte(values[i])
		sl.insert(value, "b")
		sl.insert(value, "a")
		clear(value)
	}
	for i, want := range values {
		for j, m := range []string{"a", "b"} {
			n := sl.seek(2*i + j).node()
			if n == nil || string(n.value) != want || n.member != m {
				t.Fatalf("rank %d: got %+v, want %q %q", 2*i+j, n, want, m)
			}
		}
	}
	for _, v := range values {
		sl.delete([]byte(v), "a")
		sl.delete([]byte(v), "b")
	}
	if sl.length != 0 || sl.seek(0).node() != nil {
		t.Fatal("index not empty after deleting every value")
	}
}

func TestOrderUpdateAtSplitBoundary(t *testing.T) {
	var tree orderIndex
	for i := range orderWidth {
		tree.insert([]byte{byte(i * 2)}, fmt.Sprint(i))
	}
	left, right := tree.first, tree.last
	if left == right || left.n != orderWidth/2 || right.n != orderWidth/2 {
		t.Fatal("expected a freshly split leaf")
	}
	for i := range orderWidth {
		n := tree.seek(i).node()
		tree.update(n, []byte{byte(i*2 + 1)})
		if tree.seek(i).node() != n || tree.first != left || tree.last != right {
			t.Fatalf("updating member %d rebuilt freshly split pages", i)
		}
	}
	checkOrderPages(t, &tree)
}

func TestOrderPageLifecycle(t *testing.T) {
	const size = 24000
	rng := rand.New(rand.NewPCG(3, 41))
	tree := new(orderIndex)
	for _, mode := range []string{"first", "last", "random"} {
		var keys []string
		for i := range size {
			keys = append(keys, fmt.Sprintf("%05d", i))
		}
		for _, i := range rng.Perm(size) {
			tree.insert(nil, keys[i])
		}
		checkOrderPages(t, tree)
		if tree.count(func(_ []byte, m string) bool { return m < keys[size/2] }) != size/2 {
			t.Fatal("wrong rank across branch boundaries")
		}
		switch mode {
		case "last":
			slices.Reverse(keys)
		case "random":
			rng.Shuffle(size, func(i, j int) { keys[i], keys[j] = keys[j], keys[i] })
		}
		for i, key := range keys {
			tree.delete(nil, key)
			if tree.length != size-i-1 {
				t.Fatalf("%s delete %d: length %d", mode, i, tree.length)
			}
			if i%701 == 0 || tree.length < 2*orderWidth {
				checkOrderPages(t, tree)
			}
		}
	}
}

func checkOrderPages(t *testing.T, tree *orderIndex) {
	t.Helper()
	var last *orderPage
	depth := -1
	var check func(*orderPage, int) int
	check = func(p *orderPage, level int) int {
		if p.n >= orderWidth || level > 0 && p.n < orderMin || p.children != nil && p.n < 2 {
			t.Fatalf("level %d: invalid page size %d", level, p.n)
		}
		for i, k := range p.keys[:p.n] {
			if k.prefix != orderPrefix(k.node.value) || i > 0 && compareOrder(*p.keys[i-1].node, *k.node) >= 0 {
				t.Fatalf("level %d: out-of-order key %d", level, i)
			}
		}
		if p.children == nil {
			if depth == -1 {
				depth = level
			}
			if depth != level || last != p.prev || last == nil && p != tree.first || last != nil && (last.next != p || compareOrder(*last.high().node, *p.keys[0].node) >= 0) {
				t.Fatal("broken leaf chain")
			}
			last = p
			return p.n
		}
		total := 0
		for i, child := range p.children[:p.n] {
			size := check(child.page, level+1)
			if size != child.size || child.page.high() != p.keys[i] {
				t.Fatalf("level %d slot %d: wrong child size or separator", level, i)
			}
			total += size
		}
		return total
	}
	if check(tree.root, 0) != tree.length || last != tree.last || last.next != nil {
		t.Fatal("wrong tree length or final leaf")
	}
}

func TestOrderedUpdates(t *testing.T) {
	var s shard
	table := s.ensureTable("z", 1, Table|Ordered)
	values := make(map[string][]byte)
	rng := rand.New(rand.NewPCG(31, 83))
	scores := []string{"", "a", "a\x00", "a\x01", "12345678", "12345678a", "12345678b", "\xff"}
	for step := range 5000 {
		m := fmt.Sprint(rng.IntN(101))
		score := scores[rng.IntN(len(scores))]
		var old []byte
		if n := table.members[m].node; n != nil {
			old = n.value
		}
		input := []byte(score)
		s.setMember(memberRef{"z", 1, m}, entry{valueSize: uint32(len(input))}, Table|Ordered, input)
		clear(input)
		if !bytes.Equal(old, values[m]) {
			t.Fatalf("previous score for %q changed: %q, want %q", m, old, values[m])
		}
		values[m] = []byte(score)
		if step%31 != 0 && step != 4999 {
			continue
		}
		var model []modelItem
		for key, value := range values {
			model = append(model, modelItem{value, key})
		}
		slices.SortFunc(model, compareItems)
		if table.order.length != len(model) {
			t.Fatalf("step %d: length %d, want %d", step, table.order.length, len(model))
		}
		back := table.order.seek(len(model) - 1)
		for i := len(model) - 1; i >= 0; i-- {
			n := table.order.seek(i).node()
			want := model[i]
			if n == nil || back.node() != n || table.members[want.member].node != n || !bytes.Equal(n.value, want.value) {
				t.Fatalf("step %d rank %d: got %+v, want %+v", step, i, n, want)
			}
			back.step(true)
		}
		if back.node() != nil {
			t.Fatal("first node has a predecessor")
		}
	}
}

func BenchmarkOrderedUpdate(b *testing.B) {
	const size = 100003
	for _, move := range []bool{false, true} {
		b.Run(fmt.Sprint("move=", move), func(b *testing.B) {
			var s shard
			s.ensureTable("z", 1, Table|Ordered)
			members := make([]memberRef, size)
			var score [8]byte
			for i := range members {
				members[i] = memberRef{"z", 1, fmt.Sprint(i)}
				binary.BigEndian.PutUint64(score[:], uint64(2*i))
				s.setMember(members[i], entry{valueSize: 8}, Table|Ordered, score[:])
			}
			b.ReportAllocs()
			for i := 0; b.Loop(); i++ {
				j := i % size * 7919 % size
				n := 2*j + 1
				if move {
					n = 2*(size-j) - 1
				}
				if i/size%2 != 0 {
					n = 2 * j
				}
				binary.BigEndian.PutUint64(score[:], uint64(n))
				s.setMember(members[j], entry{valueSize: 8}, Table|Ordered, score[:])
			}
		})
	}
}

func BenchmarkOrderedSeek(b *testing.B) {
	stored := new(orderIndex)
	members := make(map[string]memberEntry)
	changed := make(map[string]pendingOp)
	for i := range 10003 {
		m := fmt.Sprintf("%05d", i)
		members[m] = memberEntry{node: stored.insert([]byte(m), m)}
		if i%10 == 0 {
			changed[m] = pendingOp{value: []byte(fmt.Sprintf("%05d", 10002-i))}
		}
	}
	v := newOrderedView(stored, members, changed, false)
	for b.Loop() {
		v.walk(7500, false, func(string, []byte) bool { return false })
	}
}

func TestOrderedViewModel(t *testing.T) {
	rng := rand.New(rand.NewPCG(9, 10))
	for round := range 300 {
		stored, members := new(orderIndex), make(map[string]memberEntry)
		values := make(map[string][]byte)
		for range rng.IntN(60) {
			m, v := fmt.Sprint(rng.IntN(80)), []byte{byte(rng.IntN(8))}
			if n := members[m].node; n != nil {
				stored.delete(n.value, m)
			}
			members[m], values[m] = memberEntry{node: stored.insert(v, m)}, v
		}
		changed := make(map[string]pendingOp)
		for range rng.IntN(12) {
			m := fmt.Sprint(rng.IntN(80))
			if rng.IntN(3) == 0 {
				changed[m] = pendingOp{deleted: true}
				delete(values, m)
			} else {
				v := []byte{byte(rng.IntN(8))}
				changed[m], values[m] = pendingOp{value: v}, v
			}
		}
		var model []modelItem
		for m, v := range values {
			model = append(model, modelItem{v, m})
		}
		slices.SortFunc(model, compareItems)
		view := newOrderedView(stored, members, changed, false)
		if view.length() != len(model) {
			t.Fatalf("round %d: length %d, model %d", round, view.length(), len(model))
		}
		for i := range model {
			for _, reverse := range []bool{false, true} {
				var got []modelItem
				view.walk(i, reverse, func(m string, v []byte) bool {
					got = append(got, modelItem{v, m})
					return true
				})
				want := slices.Clone(model[i:])
				if reverse {
					want = slices.Clone(model[:i+1])
					slices.Reverse(want)
				}
				if !slices.EqualFunc(got, want, func(a, b modelItem) bool { return compareItems(a, b) == 0 }) {
					t.Fatalf("round %d: walk from %d reverse %v = %v, want %v", round, i, reverse, got, want)
				}
			}
		}
		pivot := []byte{byte(rng.IntN(9))}
		want, _ := slices.BinarySearchFunc(model, modelItem{value: pivot}, compareItems)
		if got := view.count(func(v []byte, _ string) bool { return bytes.Compare(v, pivot) < 0 }); got != want {
			t.Fatalf("round %d: count below %v = %d, want %d", round, pivot, got, want)
		}
	}
}
