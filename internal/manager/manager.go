package manager

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/theaveasso/orctor/internal/queue"
	"github.com/theaveasso/orctor/internal/task"
)

var (
	ErrNoWorkers = errors.New("no workers")
	errRejected  = errors.New("worker rejected task")
)

type Manager struct {
	mu         sync.Mutex
	client     *http.Client
	nextWorker int

	Pending       queue.Queue[task.TaskEvent]
	TaskDb        map[uuid.UUID]*task.Task
	EventDb       map[uuid.UUID]*task.TaskEvent
	Workers       []string
	WorkerTaskMap map[string][]uuid.UUID
	TaskWorkerMap map[uuid.UUID]string
}

func New(worker []string) *Manager {
	return &Manager{
		client:        &http.Client{Timeout: 10 * time.Second},
		TaskDb:        make(map[uuid.UUID]*task.Task),
		EventDb:       make(map[uuid.UUID]*task.TaskEvent),
		Workers:       worker,
		WorkerTaskMap: make(map[string][]uuid.UUID),
		TaskWorkerMap: make(map[uuid.UUID]string),
	}
}

// Run sends pending work every second and syncs with workers every updateEvery.
func (m *Manager) Run(ctx context.Context, updateEvery time.Duration) {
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
func (m *Manager) selectWorker() (string, error) {
	if len(m.Workers) == 0 {
		return "", ErrNoWorkers
	}

	worker := m.Workers[m.nextWorker%len(m.Workers)]
	m.nextWorker++
	return worker, nil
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
				continue // not one of ours
			}
			mt.State = t.State
			mt.StartTime = t.StartTime
			mt.FinishTime = t.FinishTime
			mt.ContainerID = t.ContainerID
		}
		m.mu.Unlock()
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
	worker, err := m.selectWorker()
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
		// Not requeued: a task only gets a worker when its start succeeds,
		// and the API only accepts stops for tasks in TaskDb, so this can't fix itself.
		return fmt.Errorf("manager stop task %s: no worker has it", te.Task.ID)
	}

	if err := m.deleteTask(ctx, worker, te.Task.ID); err != nil {
		if !errors.Is(err, errRejected) {
			m.AddTask(te) // worker down: try again later
		}
		return fmt.Errorf("manager stop task %s on %s: %w", te.Task.ID, worker, err)
	}

	// TaskDb is not changed here: UpdateTasks brings back Completed
	// once the worker has really stopped the container.
	m.mu.Lock()
	m.EventDb[te.ID] = &te
	m.mu.Unlock()

	log.Printf("manager: sent stop for task %s to %s", te.Task.ID, worker)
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
