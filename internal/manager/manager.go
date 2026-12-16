package manager

import (
	"context"
	"errors"
	"fmt"
	"log"
	"maps"
	"math/rand/v2"
	"net"
	"net/http"
	"slices"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/theaveasso/orctor/internal/httpjson"
	"github.com/theaveasso/orctor/internal/node"
	"github.com/theaveasso/orctor/internal/queue"
	"github.com/theaveasso/orctor/internal/retry"
	"github.com/theaveasso/orctor/internal/scheduler"
	"github.com/theaveasso/orctor/internal/task"
	workerclient "github.com/theaveasso/orctor/internal/worker/client"
)

const (
	maxRestarts         = 3
	maxSendAttempts     = 5
	baseBackoffDuration = time.Second
	maxBackoffDuration  = 30 * time.Second
	startupGrace        = 10 * time.Second
)

var (
	errNoOwner = errors.New("no worker has it")
)

type pendingEvent struct {
	event         task.TaskEvent
	failedAttempt int
	retryAfter    time.Time
}

type Manager struct {
	mu        sync.Mutex
	workers   map[string]*workerclient.Client
	client    *http.Client
	scheduler scheduler.Scheduler
	nodes     []node.Node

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
		client:    &http.Client{Timeout: 10 * time.Second},
		scheduler: s,
		nodes:     n,
		workers:   wc,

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

// selectWorker picks the next worker, round robin. Caller must hold m.mu.
func (m *Manager) selectWorker(t task.Task) (string, error) {
	n, err := scheduler.Select(m.scheduler, t, m.nodes)
	if err != nil {
		return "", err
	}
	return n.Name, nil
}

func (m *Manager) enqueue(pending pendingEvent) {
	m.mu.Lock()
	defer m.mu.Unlock()

	m.Pending.Enqueue(pending)
}

func (m *Manager) AddTask(event task.TaskEvent) {
	m.enqueue(pendingEvent{event: event})
}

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
				continue
			}
			log.Printf("manager: task %s unhealthy: %v", t.ID, err)
		default:
			continue
		}

		if err := m.restartTask(ctx, t); err != nil {
			log.Printf("manager: %v", err)
		}
	}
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
