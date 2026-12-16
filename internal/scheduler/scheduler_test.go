package scheduler

import (
	"errors"
	"strings"
	"testing"

	"github.com/theaveasso/orctor/internal/node"
	"github.com/theaveasso/orctor/internal/task"
)

func nodes(names ...string) []node.Node {
	out := make([]node.Node, len(names))
	for i, n := range names {
		out[i] = node.Node{Name: n}
	}
	return out
}

func TestRoundRobinTakesTurns(t *testing.T) {
	rr := &RoundRobin{}
	ns := nodes("a", "b", "c")

	var got []string
	for range 7 {
		n, err := Select(rr, task.Task{}, ns)
		if err != nil {
			t.Fatal(err)
		}
		got = append(got, n.Name)
	}
	if s := strings.Join(got, ""); s != "abcabca" {
		t.Fatalf("got %s, want abcabca", s)
	}
}

func TestSelectWithNoNodes(t *testing.T) {
	_, err := Select(&RoundRobin{}, task.Task{}, nil)
	if !errors.Is(err, ErrNoCandidates) {
		t.Fatalf("want ErrNoCandidates, got %v", err)
	}
}

// filterNone rejects every node, to check Select stops before Score.
type filterNone struct{ scored bool }

func (f *filterNone) Filter(task.Task, []node.Node) []node.Node { return nil }
func (f *filterNone) Score(task.Task, []node.Node) map[string]float64 {
	f.scored = true
	return nil
}

func TestSelectStopsWhenFilterRejectsAll(t *testing.T) {
	s := &filterNone{}
	_, err := Select(s, task.Task{}, nodes("a", "b"))
	if !errors.Is(err, ErrNoCandidates) {
		t.Fatalf("want ErrNoCandidates, got %v", err)
	}
	if s.scored {
		t.Fatal("Score must not run when there are no candidates")
	}
}

func TestPickLowestScore(t *testing.T) {
	got := Pick(map[string]float64{"a": 0.9, "b": 0.2, "c": 0.5}, nodes("a", "b", "c"))
	if got.Name != "b" {
		t.Fatalf("got %s, want b", got.Name)
	}
}

func TestPickTieGoesToEarlierCandidate(t *testing.T) {
	scores := map[string]float64{"a": 0.5, "b": 0.1, "c": 0.1}
	for range 100 { // map order is random; the answer must not be
		if got := Pick(scores, nodes("a", "b", "c")); got.Name != "b" {
			t.Fatalf("got %s, want b", got.Name)
		}
	}
}
