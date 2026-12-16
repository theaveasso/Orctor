package worker

import (
	"context"
	"errors"
	"fmt"
	"log"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/theaveasso/orctor/internal/queue"
	"github.com/theaveasso/orctor/internal/runtime"
	"github.com/theaveasso/orctor/internal/stats"
	"github.com/theaveasso/orctor/internal/task"
)

var ErrInvalidTransition = errors.New("invalid state transition")

type Worker struct {
	mu        sync.Mutex
	Name      string
	Queue     queue.Queue[task.Task]
	Db        map[uuid.UUID]*task.Task
	TaskCount int
	Runtime   runtime.Runtime
	stats     stats.Stats
}

func New(name string, rt runtime.Runtime) *Worker {
	return &Worker{
		Name:    name,
		Db:      make(map[uuid.UUID]*task.Task),
		Runtime: rt,
	}
}

func (w *Worker) Run(ctx context.Context) {
	go w.CollectStats(ctx)
	go w.syncLoop(ctx, 5*time.Second)

	tick := time.NewTicker(time.Second)
	defer tick.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
			if err := w.RunTask(ctx); err != nil {
				log.Printf("run task: %v", err)
			}
		}
	}
}

func (w *Worker) AddTask(t task.Task) {
	w.mu.Lock()
	defer w.mu.Unlock()

	w.Queue.Enqueue(t)
}

func (w *Worker) StartTask(ctx context.Context, t task.Task) error {
	t.StartTime = time.Now().UTC()

	id, err := w.Runtime.Run(ctx, t.Config)
	if id != "" {
		t.ContainerID = id
	}
	if err != nil {
		t.State = task.Failed
		w.save(t)
		return fmt.Errorf("start task %s: %w", t.ID, err)
	}

	t.State = task.Running
	w.save(t)
	log.Printf("task %s running in container %.12s", t.ID, t.ContainerID)
	return nil
}

func (w *Worker) StopTask(ctx context.Context, t task.Task) error {
	if err := w.Runtime.Stop(ctx, t.ContainerID); err != nil {
		return fmt.Errorf("stop task %s: %w", t.ID, err)
	}

	t.FinishTime = time.Now().UTC()
	t.State = task.Completed
	w.save(t)
	log.Printf("task %s stopped, container %.12s removed", t.ID, t.ContainerID)
	return nil
}

func (w *Worker) RunTask(ctx context.Context) error {
	w.mu.Lock()
	queued, ok := w.Queue.Dequeue()
	if !ok {
		w.mu.Unlock()
		return nil
	}

	persisted, seen := w.Db[queued.ID]
	if !seen {
		persisted = &queued
		w.Db[queued.ID] = persisted
	}
	current := *persisted
	w.mu.Unlock()

	if !task.ValidStateTransition(current.State, queued.State) {
		return fmt.Errorf("worker task %s: %s -> %s: %w", queued.ID, current.State, queued.State, ErrInvalidTransition)
	}

	switch queued.State {
	case task.Scheduled:
		if current.ContainerID != "" {
			w.mu.Lock()
			w.Db[queued.ID].State = task.Scheduled
			w.mu.Unlock()

			if err := w.Runtime.Stop(ctx, current.ContainerID); err != nil {
				return fmt.Errorf("worker restart task %s: remove old container: %w", queued.ID, err)
			}
		}
		queued.ContainerID = ""
		queued.HostPorts = nil
		queued.FinishTime = time.Time{}
		return w.StartTask(ctx, queued)
	case task.Completed:
		return w.StopTask(ctx, *persisted)
	default:
		return fmt.Errorf("worker task %s: don't know how to reach %s", queued.ID, queued.State)
	}
}

func (w *Worker) GetTask(id uuid.UUID) (task.Task, bool) {
	w.mu.Lock()
	defer w.mu.Unlock()

	t, seen := w.Db[id]
	if !seen {
		return task.Task{}, false
	}

	return *t, true
}

func (w *Worker) GetTasks() []task.Task {
	w.mu.Lock()
	defer w.mu.Unlock()

	tasks := make([]task.Task, 0, len(w.Db))
	for _, t := range w.Db {
		tasks = append(tasks, *t)
	}
	return tasks
}

func (w *Worker) GetStats() stats.Stats {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.stats
}

func (w *Worker) CollectStats(ctx context.Context) {
	tick := time.NewTicker(15 * time.Second)
	defer tick.Stop()

	for {
		s, err := stats.Get(ctx)
		if err != nil {
			log.Printf("worker-collect: %v", err)
		} else {
			w.mu.Lock()
			s.TaskCount = w.runningTasks()
			w.stats = s
			w.mu.Unlock()
		}

		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
	}
}

func (w *Worker) syncLoop(ctx context.Context, every time.Duration) {
	tick := time.NewTicker(every)
	defer tick.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
			w.syncTasks(ctx)
		}
	}
}

func (w *Worker) syncTasks(ctx context.Context) {
	w.mu.Lock()
	var runnings []task.Task
	for _, t := range w.Db {
		if t.State == task.Running {
			runnings = append(runnings, *t)
		}
	}
	w.mu.Unlock()

	for _, t := range runnings {
		st, err := w.Runtime.Inspect(ctx, t.ContainerID)
		if err != nil {
			log.Printf("worker: inspect task %s: %v", t.ID, err)
		}

		w.mu.Lock()
		cur, ok := w.Db[t.ID]
		if !ok || cur.State != task.Running {
			w.mu.Unlock()
			continue
		}

		cur.HostPorts = st.HostPorts
		if st.State != task.Running {
			cur.State = st.State
			cur.FinishTime = time.Now().UTC()
			log.Printf("worker: task %s container %.12s is %s", t.ID, t.ContainerID, st.State)
		}
		w.mu.Unlock()
	}
}

func (w *Worker) save(t task.Task) {
	w.mu.Lock()
	defer w.mu.Unlock()

	w.Db[t.ID] = &t
}

func (w *Worker) runningTasks() int {
	var count int
	for _, t := range w.Db {
		if t.State == task.Running {
			count++
		}
	}
	return count
}
