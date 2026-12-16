package docker

import (
	"context"
	"fmt"
	"log"
	"time"

	cerrdefs "github.com/containerd/errdefs"
	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/client"

	"github.com/theaveasso/orctor/internal/runtime"
	"github.com/theaveasso/orctor/internal/task"
)

type Docker struct {
	client *client.Client
}

func New() (*Docker, error) {
	c, err := client.New(client.FromEnv)
	if err != nil {
		return nil, err
	}
	return &Docker{client: c}, nil
}

func (d *Docker) Run(ctx context.Context, cfg task.Config) (string, error) {
	start := time.Now()
	log.Printf("docker pulling %s", cfg.Image)
	resp, err := d.client.ImagePull(ctx, cfg.Image, client.ImagePullOptions{})
	if err != nil {
		return "", fmt.Errorf("docker pull %s: %w", cfg.Image, err)
	}
	defer resp.Close()
	if err := resp.Wait(ctx); err != nil {
		return "", fmt.Errorf("docker pull %s: %w", cfg.Image, err)
	}
	log.Printf("docker pulled %s in %s", cfg.Image, time.Since(start).Round(time.Millisecond))

	restart := cfg.RestartPolicy
	if restart == "" {
		restart = "no"
	}

	config := &container.Config{Image: cfg.Image, Cmd: cfg.Cmd, Env: cfg.Env, ExposedPorts: cfg.ExposedPorts}
	hostConfig := &container.HostConfig{
		RestartPolicy: container.RestartPolicy{Name: container.RestartPolicyMode(restart)},
		Resources: container.Resources{
			Memory:   cfg.Memory,                     // bytes
			NanoCPUs: int64(cfg.Cpu * 1_000_000_000), // 1.0 = one CPU
		},
		PublishAllPorts: true,
	}

	created, err := d.client.ContainerCreate(ctx, client.ContainerCreateOptions{
		Name: cfg.Name, Config: config, HostConfig: hostConfig,
	})
	if err != nil {
		return "", fmt.Errorf("docker create %s: %w", cfg.Image, err)
	}

	if _, err := d.client.ContainerStart(ctx, created.ID, client.ContainerStartOptions{}); err != nil {
		return created.ID, fmt.Errorf("docker start %s: %w", cfg.Image, err)
	}

	return created.ID, nil
}

func (d *Docker) Stop(ctx context.Context, containerID string) error {
	if _, err := d.client.ContainerStop(ctx, containerID, client.ContainerStopOptions{}); err != nil {
		if cerrdefs.IsNotFound(err) {
			return nil
		}
		return fmt.Errorf("docker stop %s: %w", containerID, err)
	}

	if _, err := d.client.ContainerRemove(ctx, containerID, client.ContainerRemoveOptions{RemoveVolumes: true}); err != nil {
		return fmt.Errorf("docker remove %s: %w", containerID, err)
	}
	return nil
}

// Inspect asks Docker what state the container is in and maps it to
// orctor's task.State.
func (d *Docker) Inspect(ctx context.Context, containerID string) (runtime.Status, error) {
	res, err := d.client.ContainerInspect(ctx, containerID, client.ContainerInspectOptions{})
	if err != nil {
		if cerrdefs.IsNotFound(err) {
			return runtime.Status{State: task.Failed}, fmt.Errorf("docker inspect %s: container is gone %w", containerID, err)
		}
		return runtime.Status{State: task.Failed}, fmt.Errorf("docker inspect %s: %w", containerID, err)
	}

	state, err := dockerState(res.Container.State, containerID)
	if err != nil {
		return runtime.Status{State: task.Failed}, fmt.Errorf("docker inspect %s: %w", containerID, err)
	}

	return runtime.Status{State: state, HostPorts: hostPorts(res.Container.NetworkSettings)}, nil
}

func dockerState(s *container.State, containerID string) (task.State, error) {
	if s == nil {
		return task.Failed, fmt.Errorf("docker inspect %s: no state returned", containerID)
	}
	switch s.Status {
	case container.StateCreated:
		return task.Scheduled, nil
	case container.StateRunning:
		return task.Running, nil
	case container.StateExited:
		if s.ExitCode == 0 && !s.OOMKilled {
			return task.Completed, nil
		}
		return task.Failed, nil
	case container.StateRemoving:
		return task.Completed, nil
	case container.StateDead:
		return task.Failed, nil
	default:
		return task.Failed, fmt.Errorf("docker inspect %s: unknown docker state %q", containerID, s.Status)
	}
}

func hostPorts(ns *container.NetworkSettings) map[string]string {
	out := map[string]string{}
	if ns == nil {
		return out
	}

	for port, binding := range ns.Ports {
		if len(binding) > 0 {
			out[port.String()] = binding[0].HostPort
		}
	}
	return out
}

var _ runtime.Runtime = (*Docker)(nil)
