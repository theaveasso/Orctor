package main

import (
	"context"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"time"

	"github.com/google/uuid"
	"github.com/theaveasso/orctor/internal/manager"
	"github.com/theaveasso/orctor/internal/runtime/docker"
	"github.com/theaveasso/orctor/internal/task"
	"github.com/theaveasso/orctor/internal/worker"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()

	addr := os.Getenv("ORCTOR_ADDR")
	if addr == "" {
		addr = "localhost:5555"
	}

	rt, err := docker.New()
	if err != nil {
		log.Fatal(err)
	}

	w := worker.New("worker-1", rt)
	api := &worker.Api{Worker: w}
	m := manager.New([]string{addr})
	for i := range 3 {
		id := uuid.New()
		m.AddTask(task.TaskEvent{
			ID:        uuid.New(),
			State:     task.Running,
			Timestamp: time.Now().UTC(),
			Task: task.Task{
				Config: task.Config{Name: fmt.Sprintf("orctor-%d-%s", i, id.String()[:8]), Image: "strm/helloworld-http"},
				ID:     id,
				State:  task.Scheduled,
			},
		})
	}

	srv := &http.Server{
		Addr:              addr,
		Handler:           api.Routes(),
		ReadHeaderTimeout: 5 * time.Second,
	}

	go runTasks(ctx, w)
	go runManager(ctx, m)
	go w.CollectStats(ctx)

	go func() {
		log.Printf("worker API on http://%s", addr)
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatal(err)
		}
	}()

	<-ctx.Done()
	log.Println("shutting down")
	shutDownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := srv.Shutdown(shutDownCtx); err != nil {
		log.Fatal(err)
	}
}

func runTasks(ctx context.Context, w *worker.Worker) {
	tick := time.NewTicker(time.Second)
	defer tick.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
			if err := w.RunTask(ctx); err != nil {
				log.Printf("run task: %v", err)
			}
		}
	}
}

func runManager(ctx context.Context, m *manager.Manager) {
	send := time.NewTicker(time.Second)
	update := time.NewTicker(15 * time.Second)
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
			for _, t := range m.GetTasks() {
				log.Printf("manager: task %s %s", t.ID, t.State)
			}
		}
	}
}
