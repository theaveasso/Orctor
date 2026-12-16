package scheduler

import (
	"github.com/theaveasso/orctor/internal/node"
	"github.com/theaveasso/orctor/internal/task"
)

type RoundRobin struct {
	next int
}

var _ Scheduler = (*RoundRobin)(nil)

func (r *RoundRobin) Filter(_ task.Task, nodes []node.Node) []node.Node {
	return nodes
}

func (r *RoundRobin) Score(t task.Task, nodes []node.Node) map[string]float64 {
	turn := r.next % len(nodes)
	r.next++

	scores := make(map[string]float64)
	for i, n := range nodes {
		scores[n.Name] = 1
		if i == turn {
			scores[n.Name] = 0
		}
	}
	return scores
}
