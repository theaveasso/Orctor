package main

import (
	"context"
	"log"
	"net/http"
	"os"
	"os/signal"
	"time"

	"github.com/theaveasso/orctor/internal/runtime/docker"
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

	srv := &http.Server{
		Addr:              addr,
		Handler:           api.Routes(),
		ReadHeaderTimeout: 5 * time.Second,
	}

	go runTasks(ctx, w)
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
