package stats

import (
	"context"
	"fmt"
	"time"

	"github.com/shirou/gopsutil/v4/cpu"
	"github.com/shirou/gopsutil/v4/disk"
	"github.com/shirou/gopsutil/v4/mem"
)

type Stats struct {
	MemTotal        uint64
	MemAvailable    uint64
	MemUsedPercent  float64
	DiskTotal       uint64
	DiskFree        uint64
	DiskUsedPercent float64
	CpuPercent      float64
	CpuCores        int
	TaskCount       int
	CollectedAt     time.Time
}

func Get(ctx context.Context) (Stats, error) {
	m, err := mem.VirtualMemoryWithContext(ctx)
	if err != nil {
		return Stats{}, fmt.Errorf("stats-memory: %w", err)
	}

	d, err := disk.UsageWithContext(ctx, "/")
	if err != nil {
		return Stats{}, fmt.Errorf("stats-disk: %w", err)
	}

	c, err := cpu.PercentWithContext(ctx, 0, false)
	if err != nil {
		return Stats{}, fmt.Errorf("stats-cpu: %w", err)
	}

	cores, err := cpu.CountsWithContext(ctx, true)
	if err != nil {
		return Stats{}, fmt.Errorf("stats-cpu-count: %w", err)
	}

	return Stats{
		MemTotal:        m.Total,
		MemAvailable:    m.Available,
		MemUsedPercent:  m.UsedPercent,
		DiskTotal:       d.Total,
		DiskFree:        d.Free,
		DiskUsedPercent: d.UsedPercent,
		CpuPercent:      c[0],
		CpuCores:        cores,
		CollectedAt:     time.Now().UTC(),
	}, nil
}
