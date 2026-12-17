package manager

import (
	"context"
	"errors"
	"fmt"
	"log"
	"math/rand/v2"
	"time"

	"github.com/theaveasso/orctor/internal/httpjson"
	"github.com/theaveasso/orctor/internal/retry"
	"github.com/theaveasso/orctor/internal/scheduler"
	"github.com/theaveasso/orctor/internal/task"
)

type pendingEvent struct {
	event         task.TaskEvent
	failedAttempt int
	retryAfter    time.Time
}

func (m *Manager) AddTask(event task.TaskEvent) {
	m.enqueue(pendingEvent{event: event})
}

func (m *Manager) SendWork(ctx context.Context) error {
	m.mu.Lock()
	next, found := m.Pending.Dequeue()
	m.mu.Unlock()
	if !found {
		return nil
	}

	if time.Now().Before(next.retryAfter) {
		m.enqueue(next)
		return nil
	}

	var err error
	if next.event.State == task.Completed {
		err = m.sendStop(ctx, next.event)
	} else {
		err = m.sendStart(ctx, next.event)
	}
	if err == nil {
		return nil
	}

	if errors.Is(err, errNoOwner) || !httpjson.Retryable(err) {
		return err
	}

	next.failedAttempt++
	if next.failedAttempt >= maxSendAttempts {
		log.Printf("manager: giving up on event %s after %d attempts: %v", next.event.ID, next.failedAttempt, err)
		return err
	}
	wait := retry.Jitter(retry.Backoff(next.failedAttempt, baseBackoffDuration, maxBackoffDuration), rand.Float64)
	next.retryAfter = time.Now().Add(wait)
	m.enqueue(next)
	return err
}

func (m *Manager) enqueue(pending pendingEvent) {
	m.mu.Lock()
	defer m.mu.Unlock()

	m.Pending.Enqueue(pending)
}

func (m *Manager) selectWorker(t task.Task) (string, error) {
	n, err := scheduler.Select(m.scheduler, t, m.nodes)
	if err != nil {
		return "", err
	}
	return n.Name, nil
}

func (m *Manager) sendStart(ctx context.Context, te task.TaskEvent) error {
	m.mu.Lock()
	worker, err := m.selectWorker(te.Task)
	m.mu.Unlock()
	if err != nil {
		return err
	}

	te.Task.State = task.Scheduled
	if err := m.workers[worker].StartTask(ctx, te); err != nil {
		return fmt.Errorf("manager send task %s to %s: %w", te.Task.ID, worker, err)
	}

	m.mu.Lock()
	t := te.Task
	m.TaskDb[t.ID] = &t
	m.EventDb[te.ID] = &te
	m.WorkerTaskMap[worker] = append(m.WorkerTaskMap[worker], t.ID)
	m.TaskWorkerMap[t.ID] = worker
	m.mu.Unlock()

	m.recountAllocation()
	log.Printf("manager: sent task %s to %s", t.ID, worker)
	return nil
}

func (m *Manager) sendStop(ctx context.Context, te task.TaskEvent) error {
	m.mu.Lock()
	worker, ok := m.TaskWorkerMap[te.Task.ID]
	m.mu.Unlock()
	if !ok {
		return fmt.Errorf("manager stop task %s: %w", te.Task.ID, errNoOwner)
	}

	if err := m.workers[worker].StopTask(ctx, te.Task.ID); err != nil {
		return fmt.Errorf("manager stop task %s on %s: %w", te.Task.ID, worker, err)
	}

	m.mu.Lock()
	m.EventDb[te.ID] = &te
	m.mu.Unlock()

	log.Printf("manager: sent stop for task %s to %s", te.Task.ID, worker)
	return nil
}
