package manager

import (
	"net/http"
	"time"

	"github.com/google/uuid"
	"github.com/theaveasso/orctor/internal/httpjson"
	"github.com/theaveasso/orctor/internal/task"
)

type Api struct {
	Manager *Manager
}

func (a *Api) Routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /tasks", a.startTask)
	mux.HandleFunc("GET /tasks", a.getTasks)
	mux.HandleFunc("DELETE /tasks/{taskID}", a.deleteTask)
	return mux
}

func (a *Api) startTask(w http.ResponseWriter, r *http.Request) {
	var te task.TaskEvent
	if err := httpjson.Decode(w, r, &te); err != nil {
		httpjson.Error(w, http.StatusBadRequest, "bad task event: "+err.Error())
		return
	}

	if te.Task.Image == "" {
		httpjson.Error(w, http.StatusBadRequest, "task needs an image")
		return
	}

	if te.ID == uuid.Nil {
		te.ID = uuid.New()
	}
	if te.Task.ID == uuid.Nil {
		te.Task.ID = uuid.New()
	}
	if te.Task.Name == "" {
		te.Task.Name = "orctor-" + te.Task.ID.String()[:8]
	}
	te.State = task.Running
	te.Timestamp = time.Now().UTC()

	a.Manager.AddTask(te)
	httpjson.Write(w, http.StatusCreated, te.Task)
}

func (a *Api) getTasks(w http.ResponseWriter, r *http.Request) {
	httpjson.Write(w, http.StatusOK, a.Manager.GetTasks())
}

func (a *Api) deleteTask(w http.ResponseWriter, r *http.Request) {
	id, err := uuid.Parse(r.PathValue("taskID"))
	if err != nil {
		httpjson.Error(w, http.StatusBadRequest, "taskID is not a UUID")
		return
	}

	t, ok := a.Manager.GetTask(id)
	if !ok {
		httpjson.Error(w, http.StatusNotFound, "task not found")
		return
	}

	t.State = task.Completed
	a.Manager.AddTask(task.TaskEvent{
		ID:        uuid.New(),
		State:     task.Completed,
		Timestamp: time.Now().UTC(),
		Task:      t,
	})
	w.WriteHeader(http.StatusNoContent)
}
