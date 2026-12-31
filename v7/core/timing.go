package core

import (
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/store"
)

func timingWork(j *store.Job) contract.TimingWork {
	if j.Trial != nil || j.Spec.AuthoringOrigin == "pipeline_replica" {
		return contract.TimingWork{}
	}
	return j.Spec.TimingWork()
}

func (q *Queue) timingRoute(j *store.Job, a *store.Attempt, now time.Time) (contract.Observation, bool) {
	if j == nil || a.Unsent || a.PrivateData || a.ExpiredAt != nil {
		return contract.Observation{}, false
	}
	work := timingWork(j)
	m := q.machines[a.Machine]
	if work.Project == "" || m == nil || a.TimingFingerprint == "" || a.TimingFingerprint != m.rec.Inventory.Fingerprint {
		return contract.Observation{}, false
	}
	return contract.Observation{
		Job: j.ID, At: now, Work: q.work(j),
		Machine: a.Machine, Variant: a.VariantKey, Fingerprint: a.TimingFingerprint,
		Timing: &contract.AttemptTiming{TimingWork: work, Inputs: memoryWork(j), Program: q.program(j)},
	}, true
}

func (q *Queue) recordRunTiming(o *contract.Observation, j *store.Job, a *store.Attempt, res *contract.AttemptResult) {
	if o.Outcome != contract.OutcomeAccepted || o.Comparison.Invalidated || a.StartedAt == nil || res == nil {
		return
	}
	route, ok := q.timingRoute(j, a, o.At)
	if !ok {
		return
	}
	// Use the attempt's actual checkpoint split. Older workers omit it.
	t := route.Timing
	t.Run, t.Setup, t.Resuming = res.Run, res.Setup, a.TimingResuming
	if res.Restore > 0 && res.Restore <= res.Staging && res.Staging <= res.Setup {
		t.Restore, t.RestoreBytes, t.Resuming = res.Restore, res.RestoreBytes, true
		t.Setup -= res.Restore
	} else if t.Resuming {
		t.Setup = 0 // the older worker did not separate restore from setup
	}
	// Match runtime on the route's declared inputs. Restore has its own size.
	var disk contract.JobView
	setDisk(&disk, j)
	t.InputBytes = disk.PrivateDisk.InputBytes
	t.TransferBytes = res.StagedBytes - min(res.StagedBytes, t.RestoreBytes)
	if disk.SetupDisk != nil {
		t.InputBytes -= min(t.InputBytes, disk.SetupDisk.RestoreBytes)
	}
	o.Timing = t
}

// Record the first worker-confirmed release. A withdrawn order, missing
// worker, or release inferred from a ledger cannot supply this sample.
func (q *Queue) recordReleaseTiming(w *txn, a *store.Attempt) {
	if !a.Live() || a.StartedAt == nil || a.Stop == nil {
		return
	}
	d := w.now.Sub(a.Stop.At)
	if d <= 0 {
		return
	}
	o, ok := q.timingRoute(w.jobOr(a.Ref.Job), a, w.now)
	if !ok {
		return
	}
	o.Timing.Release, o.Timing.SaveOnStop = d, a.Stop.Save
	w.obs = append(w.obs, o)
}
