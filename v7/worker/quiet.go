package worker

import (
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
	disk     uint64
	devices  uint64
	output   int64
	progress time.Time
	save     contract.SaveProgress
}

// observe returns how long the command has been silent at n. A hung process
// often still polls, so CPU counts as work only at a twentieth of the
// command's own pace while it worked. Every other signal counts if it moves.
func (q *quiet) observe(n signs) time.Duration {
	if q.last.at.IsZero() {
		q.first, q.last, q.since = n, n, n.at
		return 0
	}
	took := n.at.Sub(q.last.at).Seconds()
	if took <= 0 {
		return n.at.Sub(q.since)
	}
	cpu := (n.cpu - q.last.cpu) / took
	moved := n.disk != q.last.disk || n.devices != q.last.devices || n.output != q.last.output || !n.progress.Equal(q.last.progress) || n.save != q.last.save
	if moved || cpu > 0 && cpu*20 >= q.pace {
		q.since, q.pace = n.at, (n.cpu-q.first.cpu)/n.at.Sub(q.first.at).Seconds()
	}
	q.last = n
	q.longest = max(q.longest, n.at.Sub(q.since))
	return n.at.Sub(q.since)
}

// observeQuiet updates the attempt from a reading taken at now. An owner's
// freeze, a stop or an unmetered signal is never silence. Caller holds w.mu.
func (a *attempt) observeQuiet(now time.Time, r contract.AttemptReading) time.Duration {
	if a.phase != contract.PhaseRunning || a.mainStarted() == nil || a.stop != nil || a.frozen || !r.Metered {
		a.quiet = quiet{longest: a.quiet.longest}
		return 0
	}
	n := signs{at: now, cpu: r.CPUSeconds, disk: r.Disk.Bytes(), devices: r.DeviceWork, save: a.saveProgress}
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
