package queue

import "testing"

func TestEmptyQueue(t *testing.T) {
	var q Queue[int]
	if q.Len() != 0 {
		t.Fatalf("Len() = %d, want 0", q.Len())
	}
	v, ok := q.Dequeue()
	if ok || v != 0 {
		t.Fatalf("Dequeue() on empty = (%d, %v), want (0, false)", v, ok)
	}
}

func TestFirstInFirstOut(t *testing.T) {
	var q Queue[string]
	q.Enqueue("a")
	q.Enqueue("b")
	q.Enqueue("c")

	for _, want := range []string{"a", "b", "c"} {
		got, ok := q.Dequeue()
		if !ok || got != want {
			t.Fatalf("Dequeue() = (%q, %v), want (%q, true)", got, ok, want)
		}
	}
	if q.Len() != 0 {
		t.Fatalf("Len() after draining = %d, want 0", q.Len())
	}
}

func TestEnqueueAfterDrain(t *testing.T) {
	var q Queue[int]
	q.Enqueue(1)
	q.Dequeue()
	q.Enqueue(2)
	if got, ok := q.Dequeue(); !ok || got != 2 {
		t.Fatalf("Dequeue() = (%d, %v), want (2, true)", got, ok)
	}
}

// Pointers must not stay reachable after Dequeue, or the garbage collector
// can never free tasks the worker has already finished with.
func TestDequeueClearsSlot(t *testing.T) {
	var q Queue[*int]
	x := 1
	q.Enqueue(&x)
	q.Enqueue(nil)
	backing := q.items // same array the queue uses
	q.Dequeue()
	if backing[0] != nil {
		t.Fatal("Dequeue left the removed pointer in the backing array")
	}
}
