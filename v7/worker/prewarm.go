package worker

import (
	"context"
	"crypto/rand"
	"errors"
	"syscall"
	"time"

	"mycelium/v7/contract"
)

// A failed package manager or a resource refusal must not loop at the
// worker check-in rate. Later ranked keys can build during this cooldown.
const preparationRetry = time.Minute

var errPreparationPressure = errors.New("CPU, RAM or disk headroom needed by running work")

type preparation struct {
	key    string
	cancel context.CancelCauseFunc
	done   chan struct{}
}

func (w *worker) applyPreparation(reply contract.CheckinReply) {
	w.mu.Lock()
	defer w.mu.Unlock()
	for key := range w.prepFailures {
		if _, needed := reply.Needed[key]; !needed {
			delete(w.prepFailures, key)
		}
	}
	if p := w.preparation; p != nil {
		if _, needed := reply.Needed[p.key]; !needed || reply.Off != "" || reply.Leaving {
			p.cancel(context.Canceled)
		}
		return
	}
	r := reply.Recipe
	if r == nil || r.Key != reply.PrepareKey || reply.Off != "" || reply.Leaving {
		return
	}
	if failed := w.prepFailures[r.Key]; failed.RetryAt != nil && w.clock.Now().Before(*failed.RetryAt) {
		return
	}
	ram := w.preparationRAM(w.sample)
	if ram == 0 || w.clock.Now().Sub(w.memoryAt) > w.period || w.sample.FreeCPUs < 1 || w.diskBelowFloor(w.sample) {
		return
	}
	ctx, cancel := context.WithCancelCause(w.ctx)
	p := &preparation{key: r.Key, cancel: cancel, done: make(chan struct{})}
	delete(w.prepFailures, p.key)
	w.preparation = p
	go w.buildEnvironment(ctx, p, *r, ram)
}

func (w *worker) buildEnvironment(ctx context.Context, p *preparation, recipe contract.EnvironmentRecipe, ram uint64) {
	defer close(p.done)
	defer p.cancel(context.Canceled)
	act, err := w.cfg.Envs.Prepare(ctx, contract.EnvRequest{Recipe: recipe, BackgroundRAM: ram, OOMScoreAdj: 1000})
	if err == nil {
		w.cfg.Envs.Release(act.Key)
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	w.preparation = nil
	if cancellation := context.Cause(ctx); err != nil && !errors.Is(cancellation, context.Canceled) {
		failure := causeOf(err, contract.CauseEnvironmentBuildFailed)
		retry := w.clock.Now().Add(preparationRetry)
		report := contract.EnvironmentPreparation{State: contract.EnvironmentFailed, RetryAt: &retry}
		switch {
		case failure.LaunchFaultCode() != "":
			report.FailureID, report.Cause, report.Detail = rand.Text(), failure, failure.Reason
		case errors.Is(cancellation, errPreparationPressure) || errors.Is(err, syscall.ENOSPC) || failure.Class == "storage_full":
			report.Detail = "waiting for host or disk headroom to retry the build"
		case failure.Code == contract.CauseEnvironmentNotReady:
			report.Detail = "waiting for the environment cache to become available"
		default:
			report.Detail = "environment build failed; check the lock and worker's package tools"
			failure.Operation, failure.Code, failure.Reason = "environment", contract.CauseEnvironmentBuildFailed, report.Detail
			report.FailureID, report.Cause = rand.Text(), failure
		}
		if w.prepFailures == nil {
			w.prepFailures = map[string]contract.EnvironmentPreparation{}
		}
		w.prepFailures[p.key] = report
	}
	w.poke()
}

func (w *worker) stopPreparation() {
	w.mu.Lock()
	p := w.preparation
	w.mu.Unlock()
	if p != nil {
		p.cancel(context.Canceled)
		<-p.done
	}
}

// preparationRAM is the uncommitted physical RAM. Every live attempt keeps
// its expected growth allowance. The builder's tree is limited to this room.
// The caller holds w.mu.
func (w *worker) preparationRAM(s contract.Sample) uint64 {
	for _, pool := range s.Pools {
		if pool.Name != "ram" || pool.BlocksStart() {
			continue
		}
		free, ceiling := pool.FreeBytes-min(pool.FreeBytes, pool.ReserveBytes), pool.Ceiling()
		for ref, a := range w.attempts {
			if a.phase == contract.PhaseReleased || a.phase == contract.PhaseExited || a.phase == contract.PhaseRefused {
				continue
			}
			var reading contract.AttemptReading
			for _, r := range s.Attempts {
				if r.Ref == ref {
					reading = r
					break
				}
			}
			commit, pending := reading.MemoryCharge("ram", a.launch.Expected["ram"])
			free -= min(free, pending)
			ceiling -= min(ceiling, commit)
		}
		return min(free, ceiling)
	}
	return 0
}

func (w *worker) diskBelowFloor(s contract.Sample) bool {
	for _, vol := range s.Disk {
		if vol.FreeBytes <= vol.FloorBytes {
			return true
		}
	}
	return false
}

// checkPreparation yields only the builder when resources get tight.
// The caller holds w.mu.
func (w *worker) checkPreparation(s contract.Sample) {
	if p := w.preparation; p != nil && (w.preparationRAM(s) == 0 || w.diskBelowFloor(s)) {
		p.cancel(errPreparationPressure)
	}
}
