package manager

import (
	"context"
	"errors"
	"fmt"
	"log"
	"maps"
	"net"
	"net/http"
	"slices"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/theaveasso/orctor/internal/httpjson"
	"github.com/theaveasso/orctor/internal/task"
)

const (
	maxRestarts  = 3
	startupGrace = 10 * time.Second

	healthFailureThreshold = 3
)

type failureCounter struct {
	mu       sync.Mutex
	failures map[uuid.UUID]int
}

func newFailureCounter() *failureCounter {
	return &failureCounter{failures: make(map[uuid.UUID]int)}
}

func (c *failureCounter) Record(taskID uuid.UUID) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.failures[taskID]++
	return c.failures[taskID]
}

func (c *failureCounter) Clear(taskID uuid.UUID) {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.failures, taskID)
}

func (m *Manager) healthLoop(ctx context.Context, every time.Duration) {
	tick := time.NewTicker(every)
	defer tick.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
			m.doHealthChecks(ctx)
		}
	}
}

func (m *Manager) doHealthChecks(ctx context.Context) {
	for _, t := range m.GetTasks() {
		if t.RestartCount >= maxRestarts {
			m.healthFailures.Clear(t.ID)
			continue
		}
		switch t.State {
		case task.Failed:
			// crashed: restart
		case task.Running:
			if t.HealthCheck == "" || len(t.HostPorts) == 0 || time.Since(t.StartTime) < startupGrace {
				continue
			}
			err := m.checkHealth(ctx, t)
			if err == nil {
				m.healthFailures.Clear(t.ID)
				continue
			}
			failures := m.healthFailures.Record(t.ID)
			log.Printf("manager: task %s unhealthy (%d/%d): %v", t.ID, failures, healthFailureThreshold, err)
			if failures < healthFailureThreshold {
				continue
			}
		default:
			m.healthFailures.Clear(t.ID)
			continue
		}

		m.healthFailures.Clear(t.ID)
		if err := m.restartTask(ctx, t); err != nil {
			log.Printf("manager: %v", err)
		}
	}
}

func (m *Manager) checkHealth(ctx context.Context, t task.Task) error {
	m.mu.Lock()
	worker := m.TaskWorkerMap[t.ID]
	m.mu.Unlock()

	host, _, err := net.SplitHostPort(worker)
	if err != nil {
		return fmt.Errorf("worker address %q: %w", worker, err)
	}
	port := firstHostPort(t.HostPorts)
	if port == "" {
		return errors.New("no published port")
	}

	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	url := "http://" + net.JoinHostPort(host, port) + t.HealthCheck
	if err := httpjson.Do(ctx, m.client, http.MethodGet, url, nil, nil, http.StatusOK); err != nil {
		return fmt.Errorf("GET %s: %w", url, err)
	}
	return nil
}

func (m *Manager) restartTask(ctx context.Context, t task.Task) error {
	m.mu.Lock()
	worker, ok := m.TaskWorkerMap[t.ID]
	m.mu.Unlock()
	if !ok {
		return fmt.Errorf("restart task %s: no worker has it", t.ID)
	}

	t.State = task.Scheduled
	te := task.TaskEvent{ID: uuid.New(), State: task.Running, Timestamp: time.Now().UTC(), Task: t}
	if err := m.workers[worker].StartTask(ctx, te); err != nil {
		return fmt.Errorf("restart task %s on %s: %w", t.ID, worker, err)
	}

	m.mu.Lock()
	if mt, ok := m.TaskDb[t.ID]; ok {
		mt.State = task.Scheduled
		mt.RestartCount++
	}
	m.EventDb[te.ID] = &te
	m.mu.Unlock()

	log.Printf("manager: restarted task %s on %s (restart %d of %d)", t.ID, worker, t.RestartCount+1, maxRestarts)
	return nil
}

func firstHostPort(ports map[string]string) string {
	keys := slices.Sorted(maps.Keys(ports))
	if len(keys) == 0 {
		return ""
	}
	return ports[keys[0]]
}
