package scheduler

import (
	"errors"
	"fmt"

	"github.com/theaveasso/orctor/internal/node"
	"github.com/theaveasso/orctor/internal/task"
)

var (
	ErrNoCandidates     = errors.New("no node can run this task")
	ErrUnknownScheduler = errors.New("unknown scheduler")
)

type Scheduler interface {
	Filter(t task.Task, nodes []node.Node) []node.Node
	Score(t task.Task, nodes []node.Node) map[string]float64
}

func New(name string) (Scheduler, error) {
	switch name {
	case "", "roundrobin":
		return &RoundRobin{}, nil
	default:
		return nil, fmt.Errorf("%w %q", ErrUnknownScheduler, name)
	}
}

func Select(s Scheduler, t task.Task, nodes []node.Node) (node.Node, error) {
	candidates := s.Filter(t, nodes)
	if len(candidates) == 0 {
		return node.Node{}, ErrNoCandidates
	}
	return Pick(s.Score(t, candidates), candidates), nil
}

func Pick(scores map[string]float64, candidates []node.Node) node.Node {
	best := candidates[0]
	for _, n := range candidates[1:] {
		if scores[n.Name] < scores[best.Name] {
			best = n
		}
	}
	return best
}
