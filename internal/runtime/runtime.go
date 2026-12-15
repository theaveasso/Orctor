package runtime

import (
	"context"

	"github.com/theaveasso/orctor/internal/task"
)

type Runtime interface {
	Run(ctx context.Context, cfg task.Config) (string, error)
	Stop(ctx context.Context, containerID string) error
	Inspect(ctx context.Context, containerID string) (task.State, error)
}
