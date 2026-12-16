package manager

import (
	"bytes"
	"context"
	"encoding/json"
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
	"github.com/theaveasso/orctor/internal/node"
	"github.com/theaveasso/orctor/internal/queue"
	"github.com/theaveasso/orctor/internal/scheduler"
	"github.com/theaveasso/orctor/internal/stats"
	"github.com/theaveasso/orctor/internal/task"
)

var (
	errRejected = errors.New("worker rejected task")
)

const (
	maxRestarts  = 3
	startupGrace = 10 * time.Second
)

type Manager struct {
	mu        sync.Mutex
	client    *http.Client
	scheduler scheduler.Scheduler
	nodes     []node.Node

	Pending       queue.Queue[task.TaskEvent]
	TaskDb        map[uuid.UUID]*task.Task
	EventDb       map[uuid.UUID]*task.TaskEvent
	Workers       []string
	WorkerTaskMap map[string][]uuid.UUID
	TaskWorkerMap map[uuid.UUID]string
}

func New(workers []string, s scheduler.Scheduler) *Manager {
	n := make([]node.Node, len(workers))
	for i, w := range workers {
		n[i] = node.Node{Name: w}
	}
	return &Manager{
		client:    &http.Client{Timeout: 10 * time.Second},
		scheduler: s,
		nodes:     n,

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

func (m *Manager) AddTask(taskEvent task.TaskEvent) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.Pending.Enqueue(taskEvent)
}

func (m *Manager) UpdateTasks(ctx context.Context) {
	for _, worker := range m.Workers {
		tasks, err := m.getTasks(ctx, worker)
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

		s, err := m.getStats(ctx, worker)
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

// SendWork sends one pending event: a start goes to the next worker,
// a stop goes to the worker that already runs the task.
func (m *Manager) SendWork(ctx context.Context) error {
	m.mu.Lock()
	taskEvent, ok := m.Pending.Dequeue()
	m.mu.Unlock()
	if !ok {
		return nil
	}
	if taskEvent.State == task.Completed {
		return m.sendStop(ctx, taskEvent)
	}

	return m.sendStart(ctx, taskEvent)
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

func (m *Manager) postTask(ctx context.Context, worker string, taskEvent task.TaskEvent) error {
	body, err := json.Marshal(taskEvent)
	if err != nil {
		return err
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://"+worker+"/tasks", bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := m.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusCreated {
		var e struct {
			Error string `json:"error"`
		}
		json.NewDecoder(resp.Body).Decode(&e)
		return fmt.Errorf("%w: %s: %s", errRejected, resp.Status, e.Error)
	}
	return nil
}

func (m *Manager) getTasks(ctx context.Context, worker string) ([]task.Task, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+worker+"/tasks", nil)
	if err != nil {
		return nil, err
	}

	resp, err := m.client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("manager GET /tasks: %s", resp.Status)
	}

	var tasks []task.Task
	if err := json.NewDecoder(resp.Body).Decode(&tasks); err != nil {
		return nil, fmt.Errorf("manager decode tasks: %w", err)
	}
	return tasks, nil
}

// sendStart sends a new task to the next worker, round robin.
func (m *Manager) sendStart(ctx context.Context, te task.TaskEvent) error {
	m.mu.Lock()
	worker, err := m.selectWorker(te.Task)
	m.mu.Unlock()
	if err != nil {
		m.AddTask(te) // put it back on the queue
		return err
	}

	te.Task.State = task.Scheduled
	if err := m.postTask(ctx, worker, te); err != nil {
		if !errors.Is(err, errRejected) {
			m.AddTask(te) // worker down: try again later
		}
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

// sendStop asks the worker that runs the task to stop it.
// A stop must never go round robin: only one worker has the container.
func (m *Manager) sendStop(ctx context.Context, te task.TaskEvent) error {
	m.mu.Lock()
	worker, ok := m.TaskWorkerMap[te.Task.ID]
	m.mu.Unlock()
	if !ok {
		return fmt.Errorf("manager stop task %s: no worker has it", te.Task.ID)
	}

	if err := m.deleteTask(ctx, worker, te.Task.ID); err != nil {
		if !errors.Is(err, errRejected) {
			m.AddTask(te) // worker down: try again later
		}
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
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return err
	}
	resp, err := m.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("GET %s: %s", url, resp.Status)
	}
	return nil
}

func (m *Manager) deleteTask(ctx context.Context, worker string, id uuid.UUID) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodDelete, "http://"+worker+"/tasks/"+id.String(), nil)
	if err != nil {
		return err
	}

	resp, err := m.client.Do(req)
	if err != nil {
		return err // network error: worker unreachable
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusNoContent {
		return fmt.Errorf("%w: %s", errRejected, resp.Status)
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
	if err := m.postTask(ctx, worker, te); err != nil {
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

func (m *Manager) getStats(ctx context.Context, worker string) (stats.Stats, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+worker+"/stats", nil)
	if err != nil {
		return stats.Stats{}, err
	}

	resp, err := m.client.Do(req)
	if err != nil {
		return stats.Stats{}, err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return stats.Stats{}, fmt.Errorf("GET /stats: %s", resp.Status)
	}
	var s stats.Stats
	if err := json.NewDecoder(resp.Body).Decode(&s); err != nil {
		return stats.Stats{}, fmt.Errorf("decode stats: %w", err)
	}
	return s, nil
}

func firstHostPort(ports map[string]string) string {
	keys := slices.Sorted(maps.Keys(ports))
	if len(keys) == 0 {
		return ""
	}
	return ports[keys[0]]
}
