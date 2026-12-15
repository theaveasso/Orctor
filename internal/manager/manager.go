package manager

import (
	"fmt"

	"github.com/google/uuid"
	"github.com/theaveasso/orctor/internal/queue"
	"github.com/theaveasso/orctor/internal/task"
)

type Manager struct {
	Pending       queue.Queue[task.Task]
	TaskDb        map[string][]*task.Task
	EventDb       map[string][]*task.TaskEvent
	Workers       []string
	WorkerTaskMap map[string][]uuid.UUID
	TaskWorkerMap map[uuid.UUID]string
}

func (m *Manager) SelectWorker() {
	fmt.Println("TODO")
}

func (m *Manager) UpdateTasks() {
	fmt.Println("TODO")
}

func (m *Manager) SendWork() {
	fmt.Println("TODO")
}
