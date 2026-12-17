package manager

import (
	"context"
	"log"

	"github.com/theaveasso/orctor/internal/node"
	"github.com/theaveasso/orctor/internal/task"
)

func (m *Manager) UpdateTasks(ctx context.Context) {
	for _, worker := range m.Workers {
		tasks, err := m.workers[worker].GetTasks(ctx)
		if err != nil {
			log.Printf("manager: update from %s: %v", worker, err)
			continue
		}

		m.mu.Lock()
		for _, t := range tasks {
			mt, ok := m.TaskDb[t.ID]
			if !ok {
				continue
			}
			mt.HostPorts = t.HostPorts
			mt.State = t.State
			mt.StartTime = t.StartTime
			mt.FinishTime = t.FinishTime
			mt.ContainerID = t.ContainerID
		}
		m.mu.Unlock()

		s, err := m.workers[worker].GetStats(ctx)
		if err != nil {
			log.Printf("manager: stats from %s: %v", worker, err)
			continue
		}
		m.mu.Lock()
		if n := m.node(worker); n != nil {
			n.Cores = s.CpuCores
			n.Memory = int64(s.MemTotal)
			n.Disk = int64(s.DiskFree)
		}
		m.mu.Unlock()
	}
	m.recountAllocation()
}

func (m *Manager) node(name string) *node.Node {
	for i := range m.nodes {
		if m.nodes[i].Name == name {
			return &m.nodes[i]
		}
	}
	return nil
}

func (m *Manager) recountAllocation() {
	m.mu.Lock()
	defer m.mu.Unlock()

	for i := range m.nodes {
		n := &m.nodes[i]
		n.CpuAllocated = 0
		n.MemoryAllocated = 0
		n.TaskCount = 0

		for _, tuuid := range m.WorkerTaskMap[n.Name] {
			t, ok := m.TaskDb[tuuid]
			if !ok || t == nil {
				continue
			}
			if t.State != task.Scheduled && t.State != task.Running {
				continue
			}
			n.CpuAllocated += t.Cpu
			n.MemoryAllocated += t.Memory
			n.TaskCount++
		}
	}
}
