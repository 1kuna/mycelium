package queue

import (
	"cmp"
	"container/heap"
	"slices"
	"time"
)

type TimerKey struct {
	Record Key
	Event  string
}

type deadline[T any] struct {
	key   TimerKey
	due   time.Time
	apply func(*Tx[T]) error
	index int
}

type deadlines[T any] struct {
	pending map[TimerKey]*deadline[T]
	heap    deadlineHeap[T]
}

func (d *deadlines[T]) next() time.Time {
	if len(d.heap) != 0 {
		return d.heap[0].due
	}
	return time.Time{}
}

func (d *deadlines[T]) take(now time.Time) []deadline[T] {
	var due []deadline[T]
	for len(d.heap) != 0 && !d.heap[0].due.After(now) {
		item := heap.Pop(&d.heap).(*deadline[T])
		delete(d.pending, item.key)
		due = append(due, *item)
	}
	// Equal deadlines apply in the same order across process restarts.
	slices.SortFunc(due, func(a, b deadline[T]) int {
		if order := a.due.Compare(b.due); order != 0 {
			return order
		}
		if order := cmp.Compare(a.key.Record.Kind, b.key.Record.Kind); order != 0 {
			return order
		}
		if order := cmp.Compare(a.key.Record.ID, b.key.Record.ID); order != 0 {
			return order
		}
		return cmp.Compare(a.key.Event, b.key.Event)
	})
	return due
}

func (d *deadlines[T]) set(item deadline[T]) {
	if old := d.pending[item.key]; old != nil {
		heap.Remove(&d.heap, old.index)
		delete(d.pending, item.key)
	}
	if item.apply != nil {
		d.pending[item.key] = &item
		heap.Push(&d.heap, &item)
	}
}

type deadlineHeap[T any] []*deadline[T]

func (h deadlineHeap[T]) Len() int           { return len(h) }
func (h deadlineHeap[T]) Less(i, j int) bool { return h[i].due.Before(h[j].due) }
func (h deadlineHeap[T]) Swap(i, j int) {
	h[i], h[j] = h[j], h[i]
	h[i].index, h[j].index = i, j
}

func (h *deadlineHeap[T]) Push(value any) {
	item := value.(*deadline[T])
	item.index = len(*h)
	*h = append(*h, item)
}

func (h *deadlineHeap[T]) Pop() any {
	last := len(*h) - 1
	item := (*h)[last]
	(*h)[last] = nil
	*h = (*h)[:last]
	return item
}
