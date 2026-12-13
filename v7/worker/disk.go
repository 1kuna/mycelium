package worker

import (
	"context"
	"errors"
	"io/fs"
	"os"
	"slices"

	"mycelium/v7/contract"
	"mycelium/v7/localfs"
)

// Count the attempt's own regular files, without following links into
// shared inputs. The pre-start baseline includes staged files and views.
func attemptBytes(ctx context.Context, path string) (uint64, error) {
	root, err := os.OpenRoot(path)
	if err != nil {
		return 0, err
	}
	defer root.Close()
	var total uint64
	err = fs.WalkDir(root.FS(), ".", func(_ string, d fs.DirEntry, err error) error {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if err == nil && d.Type().IsRegular() {
			var info fs.FileInfo
			info, err = d.Info()
			if err == nil {
				total = contract.AddDisk(total, localfs.AllocatedBytes(info))
			}
		}
		if errors.Is(err, fs.ErrNotExist) {
			return nil // temporary file removed during the walk
		}
		return err
	})
	return total, err
}

// Publish completed walks with the next full free-space sample. Only one
// walk runs at a time, off the heartbeat and memory sampling paths.
func (w *worker) sampleDiskLocked(ctx context.Context, s *contract.Sample) {
	var scan []*attempt
	room := uint64(max(0, s.DiskRoom()))
	var excess uint64
	for _, a := range w.attempts {
		if !a.live() || a.rec.DiskBaseline == nil {
			continue
		}
		if !w.scanningDisk {
			scan = append(scan, a)
		}
		prev := a.diskReading
		now := contract.DiskReading{Ref: a.ref, Bytes: a.diskBytes}
		expected := a.launch.Disk.Growth
		if now.Bytes > expected {
			// Freeze new offers until the excess is freed, here or by
			// another writer. Further growth consumes that room again.
			now.Recover = prev.Recover
			if before := max(expected, prev.Bytes); now.Bytes > before {
				excess = contract.AddDisk(excess, now.Bytes-before)
			}
			if room >= now.Recover {
				now.Recover = 0
			}
		}
		a.diskReading = now
		s.DiskUsage = append(s.DiskUsage, now)
	}
	// Concurrent overruns share one free-space sample. Replacing only the
	// largest excess would let both attempts spend the same recovered bytes.
	if excess > 0 {
		target := contract.AddDisk(room, excess)
		for i, reading := range s.DiskUsage {
			a := w.attempts[reading.Ref]
			if reading.Bytes > a.launch.Disk.Growth {
				a.diskReading.Recover = max(target, reading.Recover)
				s.DiskUsage[i] = a.diskReading
			}
		}
	}
	slices.SortFunc(s.DiskUsage, func(a, b contract.DiskReading) int {
		return compareRef(a.Ref, b.Ref)
	})
	if len(scan) == 0 {
		return
	}
	w.scanningDisk = true
	go w.scanGrowth(ctx, scan)
}

func (w *worker) scanGrowth(ctx context.Context, scan []*attempt) {
	defer func() {
		w.mu.Lock()
		w.scanningDisk = false
		w.mu.Unlock()
	}()
	for _, a := range scan {
		size, err := attemptBytes(ctx, a.dirs.Root)
		if err != nil {
			continue
		}
		w.mu.Lock()
		if w.attempts[a.ref] != a || !a.live() {
			w.mu.Unlock()
			continue
		}
		baseline := *a.rec.DiskBaseline
		growth := size - min(size, baseline)
		a.diskBytes = growth
		hold, expected := a.diskHold, a.launch.Disk.Growth
		w.mu.Unlock()
		if hold != nil {
			hold.SetPending(expected - min(expected, growth))
		}
	}
}
