package worker

import (
	"log"
	"net/http"

	"github.com/google/uuid"
	"github.com/theaveasso/orctor/internal/httpjson"
	"github.com/theaveasso/orctor/internal/task"
)

type Api struct {
	Worker *Worker
}

func (a *Api) Routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /tasks", a.startTask)
	mux.HandleFunc("GET /tasks", a.getTasks)
	mux.HandleFunc("DELETE /tasks/{taskID}", a.deleteTask)
	mux.HandleFunc("GET /stats", a.getStats)

	return mux
}

func (a *Api) startTask(w http.ResponseWriter, r *http.Request) {
	var taskEvent task.TaskEvent
	if err := httpjson.Decode(w, r, &taskEvent); err != nil {
		httpjson.Error(w, http.StatusBadRequest, "bad task event: "+err.Error())
		return
	}

	a.Worker.AddTask(taskEvent.Task)
	log.Printf("worker-api: queued task %s %s", taskEvent.Task.Name, taskEvent.Task.ID)
	httpjson.Write(w, http.StatusCreated, taskEvent.Task)
}

func (a *Api) getTasks(w http.ResponseWriter, r *http.Request) {
	httpjson.Write(w, http.StatusOK, a.Worker.GetTasks())
}

func (a *Api) deleteTask(w http.ResponseWriter, r *http.Request) {
	id, err := uuid.Parse(r.PathValue("taskID"))
	if err != nil {
		httpjson.Error(w, http.StatusBadRequest, "taskID is not a UUID")
		return
	}

	t, ok := a.Worker.GetTask(id)
	if !ok {
		httpjson.Error(w, http.StatusNotFound, "no such task")
		return
	}

	t.State = task.Completed
	a.Worker.AddTask(t)
	log.Printf("worker-api: queued stop for task %s", id)
	w.WriteHeader(http.StatusNoContent)
}

func (a *Api) getStats(w http.ResponseWriter, r *http.Request) {
	httpjson.Write(w, http.StatusOK, a.Worker.GetStats())
}
