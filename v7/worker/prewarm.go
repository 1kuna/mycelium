package worker

import (
	"cmp"
	"context"
	"errors"
	"log"
	"syscall"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/env"
	"mycelium/v7/files"
)

// A failed package manager or a resource refusal must not loop at the
// worker check-in rate. Later ranked keys can build during this cooldown.
const preparationRetry = time.Minute

var errPreparationPressure = errors.New("CPU, RAM or disk headroom needed by running work")

type preparation struct {
	key     string
	id      string
	started time.Time
	running bool // inside the installer after disk admission and key acquisition
	ctx     context.Context
	cancel  context.CancelCauseFunc
	done    chan struct{}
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
		if _, needed := reply.Needed[p.key]; !needed || reply.Off != "" || reply.Leaving ||
			reply.PrepareKey != "" && reply.PrepareKey != p.key {
			p.cancel(context.Canceled)
		}
		return
	}
	r := reply.Recipe
	if r == nil || r.Key != reply.PrepareKey || reply.Off != "" || reply.Leaving ||
		(r.LockedWheels() || r.IsolatedImage()) && !w.wheelImagesReadyLocked() ||
		r.IsolatedImage() && !w.isolatesBuilds {
		return
	}
	if failed := w.prepFailures[r.Key]; failed.RetryAt != nil && w.clock.Now().Before(*failed.RetryAt) {
		return
	}
	ram := w.preparationRAM(w.sample)
	if ram == 0 || w.clock.Now().Sub(w.memoryAt) > w.period || w.sample.FreeCPUs < 1 || w.sample.AtDiskFloor() {
		return
	}
	ctx, cancel := context.WithCancelCause(w.ctx)
	p := &preparation{key: r.Key, id: reply.PrepareID, started: w.clock.Now(), ctx: ctx, cancel: cancel, done: make(chan struct{})}
	delete(w.prepFailures, p.key)
	w.preparation = p
	deadline := w.clock.After(contract.EnvironmentBuildLimit)
	go func() {
		select {
		case <-deadline:
			cancel(context.DeadlineExceeded)
		case <-ctx.Done():
		}
	}()
	go w.buildEnvironment(ctx, p, *r, ram)
}

func (w *worker) buildEnvironment(ctx context.Context, p *preparation, recipe contract.EnvironmentRecipe, ram uint64) {
	defer close(p.done)
	defer p.cancel(context.Canceled)
	isolated := recipe.IsolatedImage()
	act, err := w.cfg.Envs.Prepare(ctx, contract.EnvRequest{Recipe: recipe, BackgroundRAM: ram, OOMScoreAdj: 1000,
		BuildRunning: func(running bool) {
			w.mu.Lock()
			p.running = running
			w.mu.Unlock()
			if running {
				w.poke()
			}
		}})
	if err == nil {
		w.cfg.Envs.Release(act.Key)
	}
	var detail, detailCode string
	w.mu.Lock()
	w.preparation = nil
	if cancellation := context.Cause(ctx); err != nil && !errors.Is(cancellation, context.Canceled) {
		failure := causeOf(err, contract.CauseEnvironmentBuildFailed)
		// Keep a completed failure when cancellation or cleanup races with it.
		buildFailed := failure.Code == contract.CauseEnvironmentBuildFailed && failure.DetailCode != "" || env.IsInstallerExit(err)
		// Isolated build helpers can report a signal without wrapping cancellation.
		pressureStoppedBuild := errors.Is(cancellation, errPreparationPressure) &&
			(isolated || errors.Is(err, context.Canceled) || errors.Is(err, errPreparationPressure))
		retry := w.clock.Now().Add(preparationRetry)
		report := contract.EnvironmentPreparation{State: contract.EnvironmentFailed, RetryAt: &retry, PrepareID: p.id}
		switch {
		case !buildFailed && errors.Is(cancellation, context.DeadlineExceeded):
			report.Detail = "environment build exceeded its two-hour limit"
			report.Cause = &contract.Cause{Operation: "environment", Class: "host", Code: contract.CauseEnvironmentBuildFailed, Reason: report.Detail}
		case failure.LaunchFaultCode() != "":
			report.Cause, report.Detail = failure, failure.Reason
		case !buildFailed && (pressureStoppedBuild || errors.Is(err, syscall.ENOSPC) || errors.Is(err, files.ErrNoRoom) || failure.Class == "storage_full"):
			report.Detail = "waiting for host or disk headroom to retry the build"
		case failure.Code == contract.CauseEnvironmentNotReady:
			report.Detail = "waiting for the environment cache to become available"
		case isolated && cancellation == nil && failure.Code == contract.CauseIsolatedBuildUnavailable:
			report.Detail = failure.Reason
			detailCode = failure.DetailCode
			w.isolatesBuilds = false
			w.inventory.IsolatedEnvironmentBuilds, w.sentInv = report.Detail, false
		default:
			if isolated {
				failure.DetailCode = cmp.Or(failure.DetailCode, contract.BuildDiagnosticUnknown)
				failure.Reason = contract.BuildDiagnosticReason(failure.DetailCode)
			}
			report.Detail = cmp.Or(failure.Reason, "environment build failed; check the lock and worker's package tools")
			failure.Operation, failure.Code, failure.Reason = "environment", contract.CauseEnvironmentBuildFailed, report.Detail
			report.Cause = failure
		}
		if w.prepFailures == nil {
			w.prepFailures = map[string]contract.EnvironmentPreparation{}
		}
		w.prepFailures[p.key] = report
		detail = report.Detail
		if report.Cause != nil {
			detailCode = report.Cause.DetailCode
		}
	}
	w.mu.Unlock()
	if isolated && detail != "" {
		if detailCode != "" {
			detail = detailCode + ": " + detail
		}
		log.Printf("worker: isolated environment %s: %s", p.key, detail)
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

// checkPreparation yields only the builder when resources get tight.
// The caller holds w.mu.
func (w *worker) checkPreparation(s contract.Sample, hasRAM bool) {
	if p := w.preparation; p != nil && (hasRAM && w.preparationRAM(s) == 0 || s.AtDiskFloor()) {
		p.cancel(errPreparationPressure)
	}
}
