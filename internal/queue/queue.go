package queue

type Queue[T any] struct {
	items []T
}

// Enqueue adds v to the back of the queue.
func (q *Queue[T]) Enqueue(v T) {
	q.items = append(q.items, v)
}

// Len returns how many items are waiting.
func (q *Queue[T]) Len() int {
	return len(q.items)
}

// Dequeue removes and returns the item at the front of the queue.
func (q *Queue[T]) Dequeue() (v T, ok bool) {
	if ok = q.Len() == 0; ok {
		return v, false
	}

	v = q.items[0]

	var zero T
	q.items[0] = zero

	q.items = q.items[1:]
	return v, true
}
