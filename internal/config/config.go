package config

import (
	"errors"
	"flag"
	"fmt"
	"io/fs"
	"net"
	"os"
	"strings"
	"time"

	"github.com/joho/godotenv"
)

type Config struct {
	Worker  Worker
	Manager Manager
}

type Worker struct {
	Name string // shown in logs and, later, to the manager
	Addr string // where the worker API listens, host:port
}

type Manager struct {
	Addr        string        // where the manager API listens, host:port
	Workers     []string      // worker APIs the manager sends tasks to
	UpdateEvery time.Duration // how often the manager polls workers
	Scheduler   string
}

func Load(args []string) (Config, error) {
	if err := loadDotEnv(".env"); err != nil {
		return Config{}, err
	}

	var c Config
	fset := flag.NewFlagSet("orctor", flag.ContinueOnError)

	fset.StringVar(&c.Worker.Name, "worker-name", env("ORCTOR_WORKER_NAME", "worker-1"), "worker name")
	fset.StringVar(&c.Worker.Addr, "worker-addr", env("ORCTOR_WORKER_ADDR", "localhost:5555"), "worker API listen address")
	fset.StringVar(&c.Manager.Addr, "manager-addr", env("ORCTOR_MANAGER_ADDR", "localhost:5556"), "manager API listen address")
	fset.StringVar(&c.Manager.Scheduler, "manager-scheduler", env("ORCTOR_MANAGER_SCHEDULER", "roundrobin"), "roundrobin or epvm")

	workers := fset.String("manager-workers", env("ORCTOR_MANAGER_WORKERS", ""),
		"comma-separated worker addresses (default: the local worker)")

	updateEvery, err := envDuration("ORCTOR_MANAGER_UPDATE_EVERY", 5*time.Second)
	if err != nil {
		return Config{}, err
	}
	fset.DurationVar(&c.Manager.UpdateEvery, "manager-update-every", updateEvery, "how often the manager polls workers")

	if err := fset.Parse(args); err != nil {
		return Config{}, err
	}

	c.Manager.Workers = splitList(*workers)
	if len(c.Manager.Workers) == 0 {
		c.Manager.Workers = []string{c.Worker.Addr}
	}

	return c, c.Validate()
}

func (c Config) Validate() error {
	var errs []error

	check := func(name, addr string) {
		if _, _, err := net.SplitHostPort(addr); err != nil {
			errs = append(errs, fmt.Errorf("%s %q: %w", name, addr, err))
		}
	}
	check("worker address", c.Worker.Addr)
	check("manager address", c.Manager.Addr)
	for _, w := range c.Manager.Workers {
		check("manager worker", w)
	}

	if c.Worker.Addr == c.Manager.Addr {
		errs = append(errs, fmt.Errorf("worker and manager both listen on %s", c.Worker.Addr))
	}
	if c.Worker.Name == "" {
		errs = append(errs, errors.New("worker name is empty"))
	}
	if c.Manager.UpdateEvery <= 0 {
		errs = append(errs, fmt.Errorf("manager update interval must be > 0, got %s", c.Manager.UpdateEvery))
	}

	return errors.Join(errs...)
}

func loadDotEnv(path string) error {
	err := godotenv.Load(path) // never overrides variables that are already set
	if err == nil || errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	return fmt.Errorf("load %s: %w", path, err)
}

func env(key, def string) string {
	if v, ok := os.LookupEnv(key); ok && v != "" {
		return v
	}
	return def
}

func envDuration(key string, def time.Duration) (time.Duration, error) {
	v := env(key, "")
	if v == "" {
		return def, nil
	}
	d, err := time.ParseDuration(v)
	if err != nil {
		return 0, fmt.Errorf("%s=%q: want a duration like 5s or 1m", key, v)
	}
	return d, nil
}

func splitList(s string) []string {
	var out []string
	for part := range strings.SplitSeq(s, ",") {
		if p := strings.TrimSpace(part); p != "" {
			out = append(out, p)
		}
	}
	return out
}
