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
	errRejected  = errors.New("worker reject task")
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
		for _, task := range tasks {
			mt, ok := m.TaskDb[task.ID]
			if !ok {
				continue
			}
			mt.State = task.State
			mt.StartTime = task.StartTime
			mt.FinishTime = task.FinishTime
			mt.ContainerID = task.ContainerID
		}
		m.mu.Unlock()
	}
}

func (m *Manager) SendWork(ctx context.Context) error {
	m.mu.Lock()
	taskEvent, ok := m.Pending.Dequeue()
	if !ok {
		m.mu.Unlock()
		return nil
	}
	worker, err := m.selectWorker()
	m.mu.Unlock()
	if err != nil {
		m.AddTask(taskEvent) // put it back to queue
		return err
	}

	taskEvent.Task.State = task.Scheduled
	if err := m.postTask(ctx, worker, taskEvent); err != nil {
		if !errors.Is(err, errRejected) {
			m.AddTask(taskEvent) // put it back to queue
		}
		return fmt.Errorf("manager send task %s to %s: %w", taskEvent.ID, worker, err)
	}

	m.mu.Lock()
	task := taskEvent.Task
	m.TaskDb[task.ID] = &task
	m.EventDb[taskEvent.ID] = &taskEvent
	m.WorkerTaskMap[worker] = append(m.WorkerTaskMap[worker], task.ID)
	m.TaskWorkerMap[task.ID] = worker
	m.mu.Unlock()

	log.Printf("manager: sent task %s to %s", task.ID, worker)
	return nil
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
