package worker

import (
	"context"
	"errors"
	"testing"

	"github.com/google/uuid"
	"github.com/theaveasso/orctor/internal/task"
)

// fakeRuntime stands in for Docker. This is why Worker depends on
// runtime.Runtime: tests run without a Docker daemon.
type fakeRuntime struct {
	runErr  error
	runs    []task.Config
	stopped []string
}

func (f *fakeRuntime) Run(_ context.Context, cfg task.Config) (string, error) {
	f.runs = append(f.runs, cfg)
	if f.runErr != nil {
		return "", f.runErr
	}
	return "container-1", nil
}

func (f *fakeRuntime) Stop(_ context.Context, id string) error {
	f.stopped = append(f.stopped, id)
	return nil
}

func (f *fakeRuntime) Inspect(context.Context, string) (task.State, error) {
	return task.Running, nil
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
