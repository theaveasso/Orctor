package main

import (
	"context"
	"errors"
	"log"
	"net/http"
	"os"
	"os/signal"
	"time"

	"github.com/theaveasso/orctor/internal/config"
	"github.com/theaveasso/orctor/internal/manager"
	"github.com/theaveasso/orctor/internal/runtime/docker"
	"github.com/theaveasso/orctor/internal/scheduler"
	"github.com/theaveasso/orctor/internal/worker"
)

func main() {
	cfg, err := config.Load(os.Args[1:])
	if err != nil {
		log.Fatalf("config: %v", err)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()

	rt, err := docker.New()
	if err != nil {
		log.Fatalf("config: %v", err)
	}

	s, err := scheduler.New(cfg.Manager.Scheduler)
	if err != nil {
		log.Fatal(err)
	}
	w := worker.New(cfg.Worker.Name, rt)
	m := manager.New(cfg.Manager.Workers, s)

	go w.Run(ctx)
	go m.Run(ctx, cfg.Manager.UpdateEvery)

	servers := []*http.Server{
		serve("worker", cfg.Worker.Addr, (&worker.Api{Worker: w}).Routes()),
		serve("manager", cfg.Manager.Addr, (&manager.Api{Manager: m}).Routes()),
	}

	<-ctx.Done()
	log.Println("shutting down")
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	for _, srv := range servers {
		if err := srv.Shutdown(shutdownCtx); err != nil {
			log.Printf("shutdown %s: %v", srv.Addr, err)
		}
	}
}

// serve starts an HTTP server in the background and returns it for Shutdown.
func serve(name, addr string, h http.Handler) *http.Server {
	srv := &http.Server{Addr: addr, Handler: h, ReadHeaderTimeout: 5 * time.Second}
	go func() {
		log.Printf("%s API on http://%s", name, addr)
		// ErrServerClosed is the normal result of Shutdown, not a failure.
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Fatalf("%s API: %v", name, err)
		}
	}()
	return srv
}
