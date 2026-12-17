package manager

import (
	"context"
	"errors"
	"log"
	"net/http"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/theaveasso/orctor/internal/node"
	"github.com/theaveasso/orctor/internal/queue"
	"github.com/theaveasso/orctor/internal/scheduler"
	"github.com/theaveasso/orctor/internal/task"
	workerclient "github.com/theaveasso/orctor/internal/worker/client"
)

const (
	maxSendAttempts     = 5
	baseBackoffDuration = time.Second
	maxBackoffDuration  = 30 * time.Second
)

var (
	errNoOwner = errors.New("no worker has it")
)

type Manager struct {
	mu             sync.Mutex
	workers        map[string]*workerclient.Client
	client         *http.Client
	scheduler      scheduler.Scheduler
	nodes          []node.Node
	healthFailures *failureCounter

	Pending       queue.Queue[pendingEvent]
	TaskDb        map[uuid.UUID]*task.Task
	EventDb       map[uuid.UUID]*task.TaskEvent
	Workers       []string
	WorkerTaskMap map[string][]uuid.UUID
	TaskWorkerMap map[uuid.UUID]string
}

func New(workers []string, s scheduler.Scheduler) *Manager {
	n := make([]node.Node, len(workers))
	hc := &http.Client{Timeout: 10 * time.Second}
	wc := make(map[string]*workerclient.Client, len(workers))
	for i, w := range workers {
		n[i] = node.Node{Name: w}
		wc[w] = workerclient.New(w, hc)
	}
	return &Manager{
		client:         &http.Client{Timeout: 10 * time.Second},
		scheduler:      s,
		nodes:          n,
		workers:        wc,
		healthFailures: newFailureCounter(),

		TaskDb:        make(map[uuid.UUID]*task.Task),
		EventDb:       make(map[uuid.UUID]*task.TaskEvent),
		Workers:       workers,
		WorkerTaskMap: make(map[string][]uuid.UUID),
		TaskWorkerMap: make(map[uuid.UUID]string),
	}
}

// Run sends pending work every second and syncs with workers every updateEvery.
func (m *Manager) Run(ctx context.Context, updateEvery time.Duration) {
	go m.doHealthChecks(ctx)
	go m.healthLoop(ctx, 15*time.Second)

	send := time.NewTicker(time.Second)
	update := time.NewTicker(updateEvery)
	defer send.Stop()
	defer update.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-send.C:
			if err := m.SendWork(ctx); err != nil {
				log.Printf("manager: %v", err)
			}
		case <-update.C:
			m.UpdateTasks(ctx)
		}
	}
}

func (m *Manager) GetTask(id uuid.UUID) (task.Task, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	t, ok := m.TaskDb[id]
	if !ok {
		return task.Task{}, false
	}
	return *t, true
}

func (m *Manager) GetTasks() []task.Task {
	m.mu.Lock()
	defer m.mu.Unlock()

	tasks := make([]task.Task, 0, len(m.TaskDb))
	for _, t := range m.TaskDb {
		tasks = append(tasks, *t)
	}
	return tasks
}
