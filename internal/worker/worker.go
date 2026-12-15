package worker

import (
	"context"
	"errors"
	"fmt"
	"log"
	"time"

	"github.com/google/uuid"
	"github.com/theaveasso/orctor/internal/queue"
	"github.com/theaveasso/orctor/internal/runtime"
	"github.com/theaveasso/orctor/internal/task"
)

// ErrInvalidTransition is returned by RunTask when the queued state can't
// follow the state the worker already has for that task.
var ErrInvalidTransition = errors.New("invalid state transition")

type Worker struct {
	Name      string
	Queue     queue.Queue[task.Task]
	Db        map[uuid.UUID]*task.Task
	TaskCount int
	Runtime   runtime.Runtime
}

func New(name string, rt runtime.Runtime) *Worker {
	return &Worker{
		Name:    name,
		Db:      make(map[uuid.UUID]*task.Task),
		Runtime: rt,
	}
}

func (w *Worker) AddTask(t task.Task) {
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
		w.Db[t.ID] = &t
		return fmt.Errorf("start task %s: %w", t.ID, err)
	}

	t.State = task.Running
	w.Db[t.ID] = &t
	log.Printf("task %s running in container %.12s", t.ID, t.ContainerID)
	return nil
}

func (w *Worker) StopTask(ctx context.Context, t task.Task) error {
	if err := w.Runtime.Stop(ctx, t.ContainerID); err != nil {
		return fmt.Errorf("stop task %s: %w", t.ID, err)
	}

	t.FinishTime = time.Now().UTC()
	t.State = task.Completed
	w.Db[t.ID] = &t
	log.Printf("task %s stopped, container %.12s removed", t.ID, t.ContainerID)
	return nil
}

func (w *Worker) RunTask(ctx context.Context) error {
	queued, ok := w.Queue.Dequeue()
	if !ok {
		return nil
	}

	persisted, seen := w.Db[queued.ID]
	if !seen {
		persisted = &queued
		w.Db[queued.ID] = persisted
	}

	if !task.ValidStateTransition(persisted.State, queued.State) {
		return fmt.Errorf("worker task %s: %s -> %s: %w", queued.ID, persisted.State, queued.State, ErrInvalidTransition)
	}

	switch queued.State {
	case task.Scheduled:
		return w.StartTask(ctx, queued)
	case task.Completed:
		return w.StopTask(ctx, *persisted)
	default:
		return fmt.Errorf("worker task %s: don't know how to reach %s", queued.ID, queued.State)
	}
}

func (w *Worker) CollectStats() {
	fmt.Println("TODO")
}
