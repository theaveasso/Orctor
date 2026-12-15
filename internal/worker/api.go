package worker

import (
	"encoding/json"
	"log"
	"net/http"

	"github.com/google/uuid"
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
	r.Body = http.MaxBytesReader(w, r.Body, 1<<20)
	d := json.NewDecoder(r.Body)
	d.DisallowUnknownFields()

	var taskEvent task.TaskEvent
	if err := d.Decode(&taskEvent); err != nil {
		writeError(w, http.StatusBadRequest, "bad task event: "+err.Error())
		return
	}

	a.Worker.AddTask(taskEvent.Task)
	log.Printf("worker-api: queued task %s %s", taskEvent.Task.Name, taskEvent.Task.ID)
	writeJSON(w, http.StatusCreated, taskEvent.Task)
}

func (a *Api) getTasks(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, a.Worker.GetTasks())
}

func (a *Api) deleteTask(w http.ResponseWriter, r *http.Request) {
	id, err := uuid.Parse(r.PathValue("taskID"))
	if err != nil {
		writeError(w, http.StatusBadRequest, "taskID is not a UUID")
		return
	}

	t, ok := a.Worker.GetTask(id)
	if !ok {
		writeError(w, http.StatusNotFound, "no such task")
		return
	}

	t.State = task.Completed
	a.Worker.AddTask(t)
	log.Printf("worker-api: queued stop for task %s", id)
	w.WriteHeader(http.StatusNoContent)
}

func (a *Api) getStats(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, a.Worker.GetStats())
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(v); err != nil {
		log.Printf("worker-api: encode response: %v", err)
	}
}

func writeError(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]string{"error": msg})
}
