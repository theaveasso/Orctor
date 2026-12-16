package task

import (
	"time"

	"github.com/google/uuid"
	"github.com/moby/moby/api/types/network"
)

type State int

const (
	Pending State = iota
	Scheduled
	Running
	Completed
	Failed
)

type Config struct {
	Name          string
	Image         string
	Cmd           []string
	Env           []string
	Cpu           float64
	Memory        int64
	Disk          int64
	ExposedPorts  network.PortSet
	RestartPolicy string
	HealthCheck   string
}

type Task struct {
	Config
	ID           uuid.UUID
	ContainerID  string
	State        State
	HostPorts    map[string]string
	RestartCount int
	StartTime    time.Time `json:",omitzero"`
	FinishTime   time.Time `json:",omitzero"`
}

type TaskEvent struct {
	ID        uuid.UUID
	State     State
	Timestamp time.Time
	Task      Task
}
