package node

type Node struct {
	Name            string
	Cores           int
	Memory          int64
	MemoryAllocated int64
	Disk            int64
	CpuAllocated    float64
	TaskCount       int
}
