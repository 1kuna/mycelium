package worker

import (
	"log"
	"os"
	"path/filepath"
	"time"

	"mycelium/v7/contract"
)

// quiet follows one running command's signs of work. The worker measures
// silence and the queue, which knows how earlier runs behaved, judges it.
type quiet struct {
	last    signs
	first   signs
	since   time.Time // last sign of work
	pace    float64   // CPU cores used on average up to since
	longest time.Duration
}

type signs struct {
	at       time.Time
	cpu      float64
	waited   time.Duration // for a processor that other work had
	disk     uint64
	devices  uint64
	output   int64
	progress time.Time
	save     contract.SaveProgress
}

// observe returns how long the command has been silent at n. A hung process
// often still polls, so CPU counts as work only at a twentieth of the
// command's own pace while it worked. Time it waited for a processor doesn't
// count: it could show nothing. Every other signal counts if it moves.
func (q *quiet) observe(n signs) time.Duration {
	if q.last.at.IsZero() {
		q.first, q.last, q.since = n, n, n.at
		return 0
	}
	between := n.at.Sub(q.last.at)
	if between <= 0 {
		return n.at.Sub(q.since)
	}
	waited := min(n.waited-q.last.waited, between) // that was read a moment later
	q.since = q.since.Add(waited)
	took := max((between - waited).Seconds(), 0.001)
	cpu := (n.cpu - q.last.cpu) / took
	moved := n.disk != q.last.disk || n.devices != q.last.devices || n.output != q.last.output || !n.progress.Equal(q.last.progress) || n.save != q.last.save
	if moved || cpu > 0 && cpu*20 >= q.pace {
		q.since, q.pace = n.at, (n.cpu-q.first.cpu)/max(0.001, (n.at.Sub(q.first.at)-n.waited+q.first.waited).Seconds())
	}
	q.last = n
	q.longest = max(q.longest, n.at.Sub(q.since))
	return n.at.Sub(q.since)
}

// observeQuiet updates the attempt from a reading taken at now. An owner's
// freeze, a stop or an unmetered signal is never silence. Caller holds w.mu.
func (a *attempt) observeQuiet(now time.Time, r contract.AttemptReading) time.Duration {
	if a.launch.Logs == "none" || a.phase != contract.PhaseRunning || a.mainStarted() == nil || a.stop != nil || !r.Metered {
		a.quiet = quiet{longest: a.quiet.longest}
		return 0
	}
	n := signs{at: now, cpu: r.CPUSeconds, waited: r.Waited, disk: r.Disk.Bytes(), devices: r.DeviceWork, save: a.saveProgress}
	if a.spool != nil {
		n.output = a.spool.length()
	}
	if a.progress != nil {
		n.progress = a.progress.UpdatedAt
	}
	if a.checkpoint != nil {
		n.save.Generation = max(n.save.Generation, a.checkpoint.Generation)
	}
	return a.quiet.observe(n)
}

// observeCheck does the same for an extension's check. An installer is left
// out: it can wait for another job's build, and holds no driver to hang in. A
// check can load every core and then go on slowly, so its earlier pace asks
// for no more than a twentieth of one core. Caller holds w.mu.
func (a *attempt) observeCheck(now time.Time, r contract.AttemptReading) time.Duration {
	if a.launch.Logs == "none" || a.stop != nil || !r.Metered {
		a.check = quiet{}
		return 0
	}
	n := signs{at: now, cpu: r.CPUSeconds, waited: r.Waited, disk: r.Disk.Bytes(), devices: r.DeviceWork}
	if a.spool != nil {
		n.output = a.spool.length()
	}
	silent := a.check.observe(n)
	a.check.pace = min(a.check.pace, 1)
	return silent
}

// keepWaited leaves the next worker how long a job has waited for a processor,
// which its wall time leaves out. Without it that limit comes sooner.
func keepWaited(dirs contract.AttemptDirs, waited time.Duration) {
	if waited > 0 {
		if err := writeAtomic(filepath.Join(dirs.Root, "waited"), []byte(waited.String())); err != nil {
			log.Printf("worker: could not record processor wait: %v", err)
		}
	}
}

func waitedBefore(dirs contract.AttemptDirs) (time.Duration, error) {
	data, err := os.ReadFile(filepath.Join(dirs.Root, "waited"))
	switch {
	case os.IsNotExist(err):
		return 0, nil
	case err != nil:
		return 0, err
	}
	d, err := time.ParseDuration(string(data))
	if err != nil {
		return 0, err
	}
	if d < 0 {
		return 0, os.ErrInvalid
	}
	return d, nil
}
