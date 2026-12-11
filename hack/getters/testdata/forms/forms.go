package forms

import "sync"

type Box struct {
	mu     sync.Mutex
	items  []int
	count  int
	events chan int
	label  string
	inner  struct {
		value int
	}
}

func (b *Box) Count() int {
	return b.count
}

func (b *Box) Snapshot() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.count
}

func (b *Box) Items() []int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.items
}

func (b *Box) Pending() (int, bool) {
	return b.count, true
}

func (b *Box) Pair() (int, int) {
	return b.count, b.count
}

func (b *Box) Events() chan int {
	return b.events
}

func (b *Box) Pointer() *int {
	return &b.count
}

func (b *Box) Deep() int {
	return b.inner.value
}

func (b *Box) Scaled(by int) int {
	return b.count * by
}

func (b *Box) hidden() int {
	return b.count
}

type quiet struct {
	value int
}

func (q *quiet) Value() int {
	return q.value
}

type Named struct {
	text string
	err  error
}

func (n *Named) String() string {
	return n.text
}

func (n *Named) Error() string {
	return n.text
}

func (n *Named) Unwrap() error {
	return n.err
}
