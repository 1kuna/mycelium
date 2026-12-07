package myce

import (
	"context"
	"errors"
	"math"
	"path/filepath"
	"runtime"
)

// RetentionCapacity measures the queue process's own host, never a worker's
// inventory. Available bytes already exclude other users of the machine.
// Unknown readings withhold optional storage; they never grant it.
type RetentionCapacity struct {
	MemoryAvailableBytes uint64 `json:"memory_available_bytes"`
	DiskAvailableBytes   uint64 `json:"disk_available_bytes"`
}

var queueHostMemorySource = NewHostMemorySource

// SetQueueHostMemorySource supplies the queue process's own host-memory probe
// during embedded process setup. It must not run concurrently with queue reads.
// Worker inventory overrides do not change this source.
func SetQueueHostMemorySource(source func(float64) (MemorySource, error)) {
	queueHostMemorySource = source
}

func queueRetentionCapacity(ctx context.Context, dir string) (RetentionCapacity, error) {
	source, err := queueHostMemorySource(0)
	if err != nil {
		return RetentionCapacity{}, err
	}
	gb, err := source(ctx)
	if err != nil || !validMemoryValue(gb) {
		return RetentionCapacity{}, errors.New("queue memory capacity unavailable")
	}
	disk, err := diskFree(dir)
	if err != nil || disk < 0 {
		return RetentionCapacity{}, errors.New("queue disk capacity unavailable")
	}
	return RetentionCapacity{MemoryAvailableBytes: uint64(math.Min(gb*(1<<30), math.MaxUint64)), DiskAvailableBytes: uint64(disk)}, nil
}

// spareCapacity is what optional diagnostics may hold: available RAM less the
// larger of the live heap and their own copy, and available disk less that copy.
func spareCapacity(capacity RetentionCapacity, stateBytes, heapBytes uint64) uint64 {
	memoryReserve := max(stateBytes, heapBytes)
	memory := capacity.MemoryAvailableBytes - min(capacity.MemoryAvailableBytes, memoryReserve)
	disk := capacity.DiskAvailableBytes - min(capacity.DiskAvailableBytes, stateBytes)
	return min(memory, disk)
}

// Capture has two simultaneous byte copies (raw input and encoded publication).
// This physical copy count bounds optional diagnostic allocation from measured
// local headroom. Missing capacity captures no extra bytes; source files remain.
func diagnosticCapacityBytes(dir string) int64 {
	capacity, err := queueRetentionCapacity(context.Background(), dir)
	if err != nil {
		return 0
	}
	var mem runtime.MemStats
	runtime.ReadMemStats(&mem)
	return int64(min(uint64(math.MaxInt64-1), spareCapacity(capacity, 0, mem.HeapAlloc)/2))
}

// measureIdleBudget sizes the optional idle history from this host's spare
// memory and disk. It runs on the tick's goroutine, outside q.mu.
func (q *Queue) measureIdleBudget(ctx context.Context) {
	read := q.retentionCapacity
	if read == nil {
		read = func(ctx context.Context) (RetentionCapacity, error) {
			return queueRetentionCapacity(ctx, filepath.Dir(q.lock.Name()))
		}
	}
	capacity, err := read(ctx)
	var mem runtime.MemStats
	runtime.ReadMemStats(&mem)
	q.idleHistory.setBudget(err == nil, spareCapacity(capacity, 0, mem.HeapAlloc))
}

// writerBusy reports measured writer pressure; optional writes yield to it.
func (q *Queue) writerBusy() bool {
	p := q.mu.pressure.Load()
	return p != nil && p.measurement().busy
}
