package bitcask

import (
	"bytes"
	"encoding/binary"
)

const (
	orderWidth      = 30
	orderMin        = orderWidth / 3
	orderMergeLimit = orderWidth/2 + orderMin
)

type orderNode struct {
	member string
	value  []byte
}

func newOrderNode(value []byte, member string) *orderNode {
	if len(value) != 8 {
		return &orderNode{member: member, value: bytes.Clone(value)}
	}
	n := new(struct {
		orderNode
		score [8]byte
	})
	copy(n.score[:], value)
	n.member, n.value = member, n.score[:]
	return &n.orderNode
}

func orderLess(v1 []byte, m1 string, v2 []byte, m2 string) bool {
	if c := bytes.Compare(v1, v2); c != 0 {
		return c < 0
	}
	return m1 < m2
}

func orderPrefix(value []byte) uint64 {
	if len(value) >= 8 {
		return binary.BigEndian.Uint64(value)
	}
	var buf [8]byte
	copy(buf[:], value)
	return binary.BigEndian.Uint64(buf[:])
}

type orderSlot struct {
	prefix uint64
	node   *orderNode
}

type orderBranch struct {
	page *orderPage
	size int
}

type orderPage struct {
	n        int
	children *[orderWidth]orderBranch
	prev     *orderPage
	next     *orderPage
	keys     [orderWidth]orderSlot
}

type orderIndex struct {
	root   *orderPage
	first  *orderPage
	last   *orderPage
	length int
}

func (p *orderPage) high() orderSlot {
	return p.keys[p.n-1]
}

func (p *orderPage) lowerBound(prefix uint64, value []byte, member string) int {
	lo, hi := 0, p.n
	for lo < hi {
		mid := (lo + hi) / 2
		s := p.keys[mid]
		if s.prefix < prefix || s.prefix == prefix && orderLess(s.node.value, s.node.member, value, member) {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	return lo
}

func (p *orderPage) add(i int, key orderSlot, child orderBranch) {
	copy(p.keys[i+1:p.n+1], p.keys[i:p.n])
	p.keys[i] = key
	if p.children != nil {
		copy(p.children[i+1:p.n+1], p.children[i:p.n])
		p.children[i] = child
	}
	p.n++
}

func (p *orderPage) drop(i int) {
	p.n--
	copy(p.keys[i:p.n], p.keys[i+1:p.n+1])
	p.keys[p.n] = orderSlot{}
	if p.children != nil {
		copy(p.children[i:p.n], p.children[i+1:p.n+1])
		p.children[p.n] = orderBranch{}
	}
}

func (t *orderIndex) split(p *orderPage) orderBranch {
	const half = orderWidth / 2
	right := &orderPage{n: half}
	copy(right.keys[:], p.keys[half:])
	clear(p.keys[half:])
	p.n = half
	if p.children == nil {
		right.prev, right.next = p, p.next
		if p.next == nil {
			t.last = right
		} else {
			p.next.prev = right
		}
		p.next = right
		return orderBranch{right, half}
	}
	right.children = new([orderWidth]orderBranch)
	copy(right.children[:], p.children[half:])
	clear(p.children[half:])
	size := 0
	for _, b := range right.children[:half] {
		size += b.size
	}
	return orderBranch{right, size}
}

func (t *orderIndex) insert(value []byte, member string) *orderNode {
	n := newOrderNode(value, member)
	t.link(n)
	return n
}

func (t *orderIndex) update(n *orderNode, value []byte) {
	t.delete(n.value, n.member)
	n.value = bytes.Clone(value)
	t.link(n)
}

func (t *orderIndex) link(n *orderNode) {
	if t.root == nil {
		t.root = new(orderPage)
		t.first, t.last = t.root, t.root
	}
	t.insertInto(t.root, orderSlot{orderPrefix(n.value), n})
	t.length++
	if t.root.n == orderWidth {
		right := t.split(t.root)
		left := orderBranch{t.root, t.length - right.size}
		t.root = &orderPage{children: &[orderWidth]orderBranch{left, right}, n: 2}
		t.root.keys[0], t.root.keys[1] = left.page.high(), right.page.high()
	}
}

func (t *orderIndex) insertInto(p *orderPage, key orderSlot) {
	i := p.lowerBound(key.prefix, key.node.value, key.node.member)
	if p.children == nil {
		p.add(i, key, orderBranch{})
		return
	}
	i = min(i, p.n-1)
	child := &p.children[i]
	t.insertInto(child.page, key)
	child.size++
	if child.page.n == orderWidth {
		right := t.split(child.page)
		child.size -= right.size
		p.add(i+1, right.page.high(), right)
	}
	p.keys[i] = child.page.high()
}

func (t *orderIndex) delete(value []byte, member string) {
	if t.length == 0 || !t.removeFrom(t.root, orderPrefix(value), value, member) {
		return
	}
	t.length--
	if t.root.n == 1 && t.root.children != nil {
		t.root = t.root.children[0].page
	}
}

func (t *orderIndex) removeFrom(p *orderPage, prefix uint64, value []byte, member string) bool {
	i := p.lowerBound(prefix, value, member)
	if i == p.n {
		return false
	}
	if p.children == nil {
		n := p.keys[i].node
		if n.member != member || !bytes.Equal(n.value, value) {
			return false
		}
		p.drop(i)
		return true
	}
	child := &p.children[i]
	if !t.removeFrom(child.page, prefix, value, member) {
		return false
	}
	child.size--
	p.keys[i] = child.page.high()
	if child.page.n < orderMin {
		t.balance(p, min(i, p.n-2))
	}
	return true
}

func (t *orderIndex) balance(parent *orderPage, i int) {
	left, right := &parent.children[i], &parent.children[i+1]
	a, b := left.page, right.page
	switch {
	case a.n+b.n <= orderMergeLimit:
		copy(a.keys[a.n:], b.keys[:b.n])
		if a.children != nil {
			copy(a.children[a.n:], b.children[:b.n])
		} else {
			a.next = b.next
			if b.next == nil {
				t.last = a
			} else {
				b.next.prev = a
			}
		}
		a.n += b.n
		left.size += right.size
		parent.drop(i + 1)
	case a.n < b.n:
		moved := moveSlot(a, a.n, b, 0)
		left.size += moved
		right.size -= moved
	default:
		moved := moveSlot(b, 0, a, a.n-1)
		left.size -= moved
		right.size += moved
	}
	parent.keys[i] = a.high()
}

func moveSlot(dst *orderPage, to int, src *orderPage, from int) int {
	child := orderBranch{size: 1}
	if src.children != nil {
		child = src.children[from]
	}
	dst.add(to, src.keys[from], child)
	src.drop(from)
	return child.size
}

func (t *orderIndex) count(below func(value []byte, member string) bool) int {
	count := 0
	for p := t.root; p != nil; {
		lo, hi := 0, p.n
		for lo < hi {
			mid := (lo + hi) / 2
			n := p.keys[mid].node
			if below(n.value, n.member) {
				lo = mid + 1
			} else {
				hi = mid
			}
		}
		if p.children == nil {
			return count + lo
		}
		for _, child := range p.children[:lo] {
			count += child.size
		}
		if lo == p.n {
			return count
		}
		p = p.children[lo].page
	}
	return count
}

type orderCursor struct {
	page *orderPage
	i    int
}

func (t *orderIndex) seek(i int) orderCursor {
	switch {
	case i < 0 || i >= t.length:
		return orderCursor{}
	case i == 0:
		return orderCursor{t.first, 0}
	case i == t.length-1:
		return orderCursor{t.last, t.last.n - 1}
	}
	p := t.root
	for p.children != nil {
		for _, child := range p.children[:p.n] {
			if i < child.size {
				p = child.page
				break
			}
			i -= child.size
		}
	}
	return orderCursor{p, i}
}

func (c orderCursor) node() *orderNode {
	if c.page == nil {
		return nil
	}
	return c.page.keys[c.i].node
}

func (c *orderCursor) step(reverse bool) {
	if reverse {
		c.i--
		if c.i < 0 {
			c.page = c.page.prev
			if c.page != nil {
				c.i = c.page.n - 1
			}
		}
		return
	}
	c.i++
	if c.i == c.page.n {
		c.page, c.i = c.page.next, 0
	}
}
