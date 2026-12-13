package worker

import (
	"context"
	"slices"

	"mycelium/v7/contract"
	"mycelium/v7/files"
)

type diskScan struct {
	a     *attempt
	root  string
	phase contract.AttemptPhase
}

// Publish completed walks with the next full free-space sample. Only one
// walk runs at a time, off the heartbeat and memory sampling paths.
func (w *worker) sampleDiskLocked(ctx context.Context, s *contract.Sample) {
	var scan []diskScan
	s.SetupWritten = w.setupWritten
	room := uint64(max(0, s.DiskRoom()))
	var excess uint64
	for _, a := range w.attempts {
		if a.phase == contract.PhaseStaging || a.phase == contract.PhasePreparing {
			s.DiskUsage = append(s.DiskUsage, contract.DiskReading{Ref: a.ref, SetupBytes: a.setupBytes,
				Staged: a.stagedInputs, Prepared: a.prepared})
			if w.scanningDisk || a.prepared {
				continue
			}
			if !a.stagedInputs && a.launch.Disk.PrivateSetup() > 0 {
				scan = append(scan, diskScan{a, a.dirs.Root, a.phase})
			} else if a.phase == contract.PhasePreparing && a.launch.Disk.Build > 0 {
				root := privateEnvironmentRoot(a.dirs)
				if npmRecipe(&a.launch) != nil {
					root = privateNPMRoot(a.dirs)
				}
				scan = append(scan, diskScan{a, root, a.phase})
			}
			continue
		}
		if !a.live() {
			continue
		}
		if a.rec.DiskBaseline == nil {
			if a.prepared && a.launch.Disk.Setup > 0 && a.mainAt == nil {
				s.DiskUsage = append(s.DiskUsage, contract.DiskReading{Ref: a.ref, Prepared: true})
			}
			continue
		}
		if !w.scanningDisk {
			scan = append(scan, diskScan{a, a.dirs.Root, a.phase})
		}
		prev := a.diskReading
		now := contract.DiskReading{Ref: a.ref, Bytes: a.diskBytes, Prepared: true}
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
	if w.scanningDisk {
		return
	}
	if len(scan) == 0 && len(s.DiskUsage) == 0 && w.preparation == nil {
		w.setupWritten = nil
		s.SetupWritten = nil
		return
	}
	w.scanningDisk = true
	go w.scanGrowth(ctx, scan)
}

func (w *worker) scanGrowth(ctx context.Context, scan []diskScan) {
	defer func() {
		w.mu.Lock()
		w.scanningDisk = false
		w.mu.Unlock()
	}()
	written := files.MeasureSetup(ctx, w.cfg.Sweeper)
	w.mu.Lock()
	w.setupWritten = written
	w.mu.Unlock()
	for _, item := range scan {
		a := item.a
		size, err := files.TreeBytes(ctx, item.root)
		if err != nil {
			continue
		}
		w.mu.Lock()
		if w.attempts[a.ref] != a || item.phase != a.phase || a.phase == contract.PhaseStaging && a.stagedInputs {
			w.mu.Unlock()
			continue
		}
		if a.phase == contract.PhaseStaging || a.phase == contract.PhasePreparing {
			a.setupBytes = size
			w.mu.Unlock()
			continue
		}
		if !a.live() || a.rec.DiskBaseline == nil {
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
