package worker

import (
	"fmt"

	"github.com/google/uuid"
	"github.com/theaveasso/orctor/internal/queue"
	"github.com/theaveasso/orctor/internal/task"
)

type Worker struct {
	Name      string
	Queue     queue.Queue[task.Task]
	Db        map[uuid.UUID]*task.Task
	TaskCount int
}

func (w *Worker) CollectStats() {
	fmt.Println("TODO")
}

func (w *Worker) RunTask() {
	fmt.Println("TODO")
}

func (w *Worker) StartTask() {
	fmt.Println("TODO")
}

func (w *Worker) StopTask() {
	fmt.Println("TODO")
}
