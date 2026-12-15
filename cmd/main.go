package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"time"

	"github.com/google/uuid"
	"github.com/theaveasso/orctor/internal/runtime/docker"
	"github.com/theaveasso/orctor/internal/task"
	"github.com/theaveasso/orctor/internal/worker"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()

	rt, err := docker.New()
	if err != nil {
		log.Fatal(err)
	}
	w := worker.New("worker-1", rt)

	t := task.Task{
		ID:    uuid.New(),
		State: task.Scheduled,
		Config: task.Config{
			Name:  "orctor-test-1",
			Image: "strm/helloworld-http",
		},
	}

	log.Printf("starting task %s", t.ID)
	w.AddTask(t)
	if err := w.RunTask(ctx); err != nil {
		log.Fatal(err)
	}

	log.Println("running for 30s (Ctrl+C to stop early)")
	select {
	case <-time.After(30 * time.Second):
	case <-ctx.Done():
	}

	log.Printf("stopping task %s", t.ID)
	t.State = task.Completed
	w.AddTask(t)
	if err := w.RunTask(context.Background()); err != nil {
		log.Fatal(err)
	}
}
