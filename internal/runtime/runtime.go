package runtime

import (
	"context"

	"github.com/theaveasso/orctor/internal/task"
)

type Status struct {
	State     task.State
	HostPorts map[string]string
}

type Runtime interface {
	Run(ctx context.Context, cfg task.Config) (string, error)
	Stop(ctx context.Context, containerID string) error
	Inspect(ctx context.Context, containerID string) (Status, error)
}
