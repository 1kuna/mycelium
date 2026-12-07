package myce

import (
	"context"
	"errors"
	"io"
	"os"
	"strconv"
	"strings"
	"time"

	"golang.org/x/sys/unix"
)

// Match managed-storage sampling's five-second cadence. No scan reads payload
// bytes. 4096 metadata entries caps CPU/syscalls even on fast large trees;
// 25ms (0.5% of the cadence) caps cooperative local scanning. ReadDir batches
// avoid WalkDir's unbounded whole-directory allocation/sort. An OS syscall can
// exceed the budget: one background collector retains that slot until return,
// without blocking control, spawning retries or treating partial totals as idle.
const livenessScanEntries = 4096
const livenessScanBudget = 25 * time.Millisecond

var errLivenessUnavailable = errors.New("liveness observation unavailable")

func livenessWorkBytes(ctx context.Context, root string) (float64, error) {
	ctx, cancel := context.WithTimeout(ctx, livenessScanBudget)
	defer cancel()
	return scanLivenessWork(ctx, root, livenessScanEntries)
}

func scanLivenessWork(ctx context.Context, root string, limit int) (float64, error) {
	entries := 0
	var total float64
	var walk func(int, string) error
	walk = func(parent int, name string) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		entries++
		if entries > limit {
			return errLivenessUnavailable
		}
		var st unix.Stat_t
		if err := unix.Fstatat(parent, name, &st, unix.AT_SYMLINK_NOFOLLOW); err != nil {
			return err
		}
		switch st.Mode & unix.S_IFMT {
		case unix.S_IFREG:
			total += float64(st.Size)
			return ctx.Err()
		case unix.S_IFDIR:
		default:
			return nil // Never follow symlinks or open special files.
		}
		fd, err := unix.Openat(parent, name, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
		if err != nil {
			return err
		}
		f := os.NewFile(uintptr(fd), "liveness-directory")
		defer f.Close()
		for {
			if err := ctx.Err(); err != nil {
				return err
			}
			batch, err := f.ReadDir(64)
			if err != nil && err != io.EOF {
				return err
			}
			for _, entry := range batch {
				if err := walk(fd, entry.Name()); err != nil {
					return err
				}
			}
			if err == io.EOF {
				return ctx.Err()
			}
		}
	}
	if err := walk(unix.AT_FDCWD, root); err != nil {
		return 0, err
	}
	return total, nil
}

// ps time is [[days-]hours:]minutes:seconds[.fraction] on Linux/macOS.
func parseLivenessCPUTime(text string) (float64, error) {
	days := 0.0
	if d, rest, ok := strings.Cut(text, "-"); ok {
		n, err := strconv.ParseUint(d, 10, 32)
		if err != nil {
			return 0, err
		}
		days, text = float64(n), rest
	}
	parts := strings.Split(text, ":")
	if len(parts) < 2 || len(parts) > 3 {
		return 0, errLivenessUnavailable
	}
	total := 0.0
	for _, p := range parts {
		n, err := strconv.ParseFloat(p, 64)
		if err != nil || !validMemoryValue(n) {
			return 0, errLivenessUnavailable
		}
		total = total*60 + n
	}
	return days*86400 + total, nil
}

// CPU comes from the attempt's one resource observer (cgroup counters, or the
// sampled process tree), including a detached custodian's published snapshot.
// A reading is compared only when its sample time advances.
func startAttemptLiveness(parent context.Context, clock Clock, interval time.Duration, p *process, spool string) *attemptLivenessSampler {
	ctx, cancel := context.WithCancel(parent)
	s := &attemptLivenessSampler{cancel: cancel, done: make(chan struct{})}
	root := attemptStorageRoot(p.job, spool)
	go func() {
		defer close(s.done)
		tick := time.NewTicker(max(interval, attemptStorageSamplePeriod))
		defer tick.Stop()
		var cpu, dir livenessCounter
		var cpuAt time.Time
		for ctx.Err() == nil {
			r := p.resourceSnapshot()
			s.mu.Lock()
			switch {
			case r == nil || r.CPU.UsageSeconds == nil:
				s.report.CPU = cpu.observe(0, errLivenessUnavailable, clock.Now(), s.report.CPU)
			case r.SampledAt.After(cpuAt):
				cpuAt = r.SampledAt
				s.report.CPU = cpu.observe(*r.CPU.UsageSeconds, nil, r.SampledAt, s.report.CPU)
			}
			s.mu.Unlock()
			n, err := livenessWorkBytes(ctx, root)
			s.mu.Lock()
			s.report.WorkDir = dir.observe(n, err, clock.Now(), s.report.WorkDir)
			s.mu.Unlock()
			select {
			case <-ctx.Done():
				return
			case <-tick.C:
			}
		}
	}()
	return s
}
