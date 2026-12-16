package worker

import (
	"context"
	"errors"
	"testing"

	"github.com/google/uuid"
	"github.com/theaveasso/orctor/internal/runtime"
	"github.com/theaveasso/orctor/internal/task"
)

// fakeRuntime stands in for Docker. This is why Worker depends on
// runtime.Runtime: tests run without a Docker daemon.
type fakeRuntime struct {
	runErr  error
	runs    []task.Config
	stopped []string

	inspectState task.State // what Inspect reports
	onInspect    func()     // runs during Inspect, to simulate work in the gap
	onStop       func()     // runs during Stop, same idea
}

func (f *fakeRuntime) Run(_ context.Context, cfg task.Config) (string, error) {
	f.runs = append(f.runs, cfg)
	if f.runErr != nil {
		return "", f.runErr
	}
	return "container-1", nil
}

func (f *fakeRuntime) Stop(_ context.Context, id string) error {
	if f.onStop != nil {
		f.onStop()
	}
	f.stopped = append(f.stopped, id)
	return nil
}

func (f *fakeRuntime) Inspect(context.Context, string) (runtime.Status, error) {
	if f.onInspect != nil {
		f.onInspect()
	}
	return runtime.Status{State: f.inspectState, HostPorts: map[string]string{"80/tcp": "32768"}}, nil
}

func newTask(state task.State) task.Task {
	return task.Task{
		ID:     uuid.New(),
		State:  state,
		Config: task.Config{Name: "web", Image: "strm/helloworld-http"},
	}
}

func TestEmptyQueueDoesNothing(t *testing.T) {
	w := New("w1", &fakeRuntime{})
	if err := w.RunTask(context.Background()); err != nil {
		t.Fatalf("RunTask on empty queue = %v, want nil", err)
	}
}

func TestNewScheduledTaskStarts(t *testing.T) {
	rt := &fakeRuntime{}
	w := New("w1", rt)
	tk := newTask(task.Scheduled)

	w.AddTask(tk)
	if err := w.RunTask(context.Background()); err != nil {
		t.Fatal(err)
	}

	if len(rt.runs) != 1 {
		t.Fatalf("runtime.Run called %d times, want 1", len(rt.runs))
	}
	got := w.Db[tk.ID]
	if got == nil || got.State != task.Running || got.ContainerID != "container-1" {
		t.Fatalf("Db[task] = %+v, want Running in container-1", got)
	}
}

func TestCompletedTaskStopsUsingKnownContainer(t *testing.T) {
	rt := &fakeRuntime{}
	w := New("w1", rt)
	tk := newTask(task.Scheduled)
	w.AddTask(tk)
	if err := w.RunTask(context.Background()); err != nil {
		t.Fatal(err)
	}

	// The stop request carries no ContainerID: only the worker knows it.
	stop := tk
	stop.State = task.Completed
	w.AddTask(stop)
	if err := w.RunTask(context.Background()); err != nil {
		t.Fatal(err)
	}

	if len(rt.stopped) != 1 || rt.stopped[0] != "container-1" {
		t.Fatalf("runtime.Stop called with %v, want [container-1]", rt.stopped)
	}
	if s := w.Db[tk.ID].State; s != task.Completed {
		t.Fatalf("state = %v, want Completed", s)
	}
}

func TestInvalidTransitionIsRejected(t *testing.T) {
	rt := &fakeRuntime{}
	w := New("w1", rt)
	tk := newTask(task.Scheduled)
	w.AddTask(tk)
	if err := w.RunTask(context.Background()); err != nil {
		t.Fatal(err)
	}

	// Running -> Pending is not in the table.
	back := tk
	back.State = task.Pending
	w.AddTask(back)
	err := w.RunTask(context.Background())
	if !errors.Is(err, ErrInvalidTransition) {
		t.Fatalf("err = %v, want ErrInvalidTransition", err)
	}
	if len(rt.runs) != 1 || len(rt.stopped) != 0 {
		t.Fatal("runtime was called for an invalid transition")
	}
}

func TestFailedStartIsRecorded(t *testing.T) {
	rt := &fakeRuntime{runErr: errors.New("image not found")}
	w := New("w1", rt)
	tk := newTask(task.Scheduled)

	w.AddTask(tk)
	if err := w.RunTask(context.Background()); err == nil {
		t.Fatal("RunTask = nil, want the runtime's error")
	}
	if s := w.Db[tk.ID].State; s != task.Failed {
		t.Fatalf("state = %v, want Failed", s)
	}
}

// runningTask puts a Running task straight into the worker's Db.
func runningTask(w *Worker) uuid.UUID {
	t := newTask(task.Running)
	t.ContainerID = "container-1"
	w.Db[t.ID] = &t
	return t.ID
}

func TestSyncMarksDeadContainer(t *testing.T) {
	w := New("w", &fakeRuntime{inspectState: task.Failed})
	id := runningTask(w)

	w.syncTasks(context.Background())

	got, _ := w.GetTask(id)
	if got.State != task.Failed || got.FinishTime.IsZero() {
		t.Fatalf("want Failed with FinishTime, got %s %v", got.State, got.FinishTime)
	}
	if got.HostPorts["80/tcp"] != "32768" {
		t.Fatalf("host ports not saved: %v", got.HostPorts)
	}
}

func TestSyncKeepsHealthyContainerRunning(t *testing.T) {
	w := New("w", &fakeRuntime{inspectState: task.Running})
	id := runningTask(w)

	w.syncTasks(context.Background())

	got, _ := w.GetTask(id)
	if got.State != task.Running || !got.FinishTime.IsZero() {
		t.Fatalf("want Running and no FinishTime, got %s %v", got.State, got.FinishTime)
	}
	if got.HostPorts["80/tcp"] != "32768" {
		t.Fatalf("host ports not saved: %v", got.HostPorts)
	}
}

// The race phase 3 guards against: the task is stopped while Docker is being
// inspected. The stop is newer information and must win.
func TestSyncDoesNotOverwriteStopDuringInspect(t *testing.T) {
	rt := &fakeRuntime{inspectState: task.Failed} // container is gone -> "Failed"
	w := New("w", rt)
	id := runningTask(w)

	rt.onInspect = func() {
		// a stop lands in the gap, after the snapshot and before the write
		w.mu.Lock()
		w.Db[id].State = task.Completed
		w.mu.Unlock()
	}

	w.syncTasks(context.Background())

	if got, _ := w.GetTask(id); got.State != task.Completed {
		t.Fatalf("stopped task must stay Completed, got %s", got.State)
	}
}

func TestSyncSkipsFinishedTasks(t *testing.T) {
	rt := &fakeRuntime{inspectState: task.Failed}
	w := New("w", rt)
	done := newTask(task.Completed)
	w.Db[done.ID] = &done

	inspected := false
	rt.onInspect = func() { inspected = true }

	w.syncTasks(context.Background())

	if inspected {
		t.Fatal("finished tasks must not be inspected")
	}
	if got, _ := w.GetTask(done.ID); got.State != task.Completed {
		t.Fatalf("got %s", got.State)
	}
}

// restart puts a task with an old container in Db, then queues a restart.
func restart(t *testing.T, from task.State) (*Worker, *fakeRuntime, uuid.UUID, error) {
	t.Helper()
	rt := &fakeRuntime{}
	w := New("w1", rt)
	old := newTask(from)
	old.ContainerID = "old-container"
	w.Db[old.ID] = &old

	again := old // the manager's copy still carries the old container ID
	again.State = task.Scheduled
	w.AddTask(again)
	return w, rt, old.ID, w.RunTask(context.Background())
}

func TestRestartFailedTaskReplacesContainer(t *testing.T) {
	w, rt, id, err := restart(t, task.Failed)
	if err != nil {
		t.Fatal(err)
	}

	if len(rt.stopped) != 1 || rt.stopped[0] != "old-container" {
		t.Fatalf("old container must be removed first, stopped = %v", rt.stopped)
	}
	got, _ := w.GetTask(id)
	if got.State != task.Running || got.ContainerID != "container-1" {
		t.Fatalf("want Running in a new container, got %s in %q", got.State, got.ContainerID)
	}
}

func TestRestartUnhealthyRunningTask(t *testing.T) {
	w, rt, id, err := restart(t, task.Running)
	if err != nil {
		t.Fatal(err)
	}

	if len(rt.stopped) != 1 || len(rt.runs) != 1 {
		t.Fatalf("want 1 stop then 1 run, got stops=%v runs=%d", rt.stopped, len(rt.runs))
	}
	if got, _ := w.GetTask(id); got.ContainerID != "container-1" {
		t.Fatalf("want new container, got %q", got.ContainerID)
	}
}

func TestCompletedTaskIsNeverRestarted(t *testing.T) {
	_, rt, _, err := restart(t, task.Completed)
	if !errors.Is(err, ErrInvalidTransition) {
		t.Fatalf("want ErrInvalidTransition, got %v", err)
	}
	if len(rt.stopped) != 0 || len(rt.runs) != 0 {
		t.Fatalf("runtime must not be touched, stops=%v runs=%d", rt.stopped, len(rt.runs))
	}
}

func TestRestartFailedStartDoesNotKeepOldContainerID(t *testing.T) {
	rt := &fakeRuntime{runErr: errors.New("no such image")}
	w := New("w1", rt)
	old := newTask(task.Failed)
	old.ContainerID = "old-container"
	w.Db[old.ID] = &old
	again := old
	again.State = task.Scheduled
	w.AddTask(again)

	if err := w.RunTask(context.Background()); err == nil {
		t.Fatal("want start error")
	}
	got, _ := w.GetTask(old.ID)
	if got.State != task.Failed || got.ContainerID != "" {
		t.Fatalf("want Failed with no container, got %s in %q", got.State, got.ContainerID)
	}
}

// Bug from the real run: the restarted task kept the old container's ports,
// so the manager health-checked a port nothing listened on.
func TestRestartDropsOldHostPorts(t *testing.T) {
	rt := &fakeRuntime{}
	w := New("w1", rt)
	old := newTask(task.Failed)
	old.ContainerID = "old-container"
	old.HostPorts = map[string]string{"7777/tcp": "32772"}
	w.Db[old.ID] = &old

	again := old // the manager's copy carries the old ports too
	again.State = task.Scheduled
	w.AddTask(again)
	if err := w.RunTask(context.Background()); err != nil {
		t.Fatal(err)
	}

	if got, _ := w.GetTask(old.ID); len(got.HostPorts) != 0 {
		t.Fatalf("new container must not inherit old ports, got %v", got.HostPorts)
	}
}

// Bug from the real run: syncTasks ran while a restart was removing the old
// container, saw it gone, and logged the restart as a crash.
func TestSyncIgnoresTaskBeingRestarted(t *testing.T) {
	rt := &fakeRuntime{inspectState: task.Failed}
	w := New("w1", rt)
	old := newTask(task.Running)
	old.ContainerID = "old-container"
	w.Db[old.ID] = &old

	inspected := false
	rt.onInspect = func() { inspected = true }
	rt.onStop = func() { w.syncTasks(context.Background()) } // sync lands mid-restart

	again := old
	again.State = task.Scheduled
	w.AddTask(again)
	if err := w.RunTask(context.Background()); err != nil {
		t.Fatal(err)
	}

	if inspected {
		t.Fatal("a task being restarted must not be inspected")
	}
	if got, _ := w.GetTask(old.ID); got.State != task.Running || !got.FinishTime.IsZero() {
		t.Fatalf("want Running with no FinishTime, got %s %v", got.State, got.FinishTime)
	}
}
