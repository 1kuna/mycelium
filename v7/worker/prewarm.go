package worker

import (
	"context"
	"errors"
	"log"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/env"
)

var errPreparationPressure = errors.New("CPU, RAM or disk headroom needed by running work")

type preparation struct {
	limits       *contract.PreparationLimits
	cleanupSince time.Time
	disk         uint64
	ram          uint64
	key          string
	id           string
	logs         bool
	started      time.Time
	running      bool // inside the installer after disk admission and key acquisition
	ctx          context.Context
	cancel       context.CancelCauseFunc
	done         chan struct{}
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
			reply.PrepareKey != p.key || reply.PrepareID != "" && reply.PrepareID != p.id {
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
	ram := w.preparationRAM(w.sample, reply.PrepareLimits)
	if ram == 0 || w.clock.Now().Sub(w.memoryAt) > w.period || w.sample.FreeCPUs < 1 || w.sample.AtDiskFloor() {
		return
	}
	disk := r.PreparationDisk(0, w.buildStaging)
	if contract.ChargeDisk(w.sample.DiskRoom(), disk) < 0 {
		return
	}
	ctx, cancel := context.WithCancelCause(w.ctx)
	p := &preparation{disk: disk, limits: reply.PrepareLimits, ram: ram, key: r.Key, id: reply.PrepareID, logs: reply.PrepareLogs, started: w.clock.Now(), ctx: ctx, cancel: cancel, done: make(chan struct{})}
	delete(w.prepFailures, p.key)
	if p.limits != nil {
		w.owners.generation++
	}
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
	act, err := w.cfg.Envs.Prepare(ctx, contract.EnvRequest{Recipe: recipe, SharedHost: p.limits != nil, BackgroundRAM: ram, OOMScoreAdj: 1000,
		BuildBudget: contract.EnvironmentBuildLimit,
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
	var reported *contract.Cause
	w.mu.Lock()
	var pending *env.BuildCleanupPending
	if errors.As(err, &pending) {
		w.buildCleanup = append(w.buildCleanup, pending)
		if p.limits != nil {
			p.cleanupSince = w.clock.Now()
			w.mu.Unlock()
			w.poke()
			return
		}
	}
	w.preparation = nil
	if cancellation := context.Cause(ctx); err != nil && !errors.Is(cancellation, context.Canceled) {
		failure := causeOf(err, contract.CauseEnvironmentBuildFailed)
		// Keep a completed failure when cancellation or cleanup races with it.
		buildFailed := failure.Code == contract.CauseEnvironmentBuildFailed && failure.DetailCode != "" || env.IsInstallerExit(err)
		headroom := environmentHeadroom(failure, err)
		// Isolated build helpers can report a signal without wrapping cancellation.
		pressureStoppedBuild := errors.Is(cancellation, errPreparationPressure) &&
			(isolated || errors.Is(err, context.Canceled) || errors.Is(err, errPreparationPressure))
		retry := w.clock.Now().Add(contract.EnvironmentRetryDelay)
		report := contract.EnvironmentPreparation{State: contract.EnvironmentFailed, RetryAt: &retry, PrepareID: p.id}
		switch {
		case !buildFailed && headroom == nil && errors.Is(cancellation, context.DeadlineExceeded):
			report.Cause = &contract.Cause{Operation: "environment", Class: "host", Code: contract.CauseEnvironmentBuildFailed,
				DetailCode: contract.BuildDiagnosticTimeout, Reason: contract.BuildDiagnosticReason(contract.BuildDiagnosticTimeout)}
		case failure.LaunchFaultCode() != "":
			report.Cause, report.Detail = failure, failure.Reason
		case !buildFailed && (pressureStoppedBuild || headroom != nil):
			report.Detail = "waiting for host or disk headroom to retry the build"
		case failure.Code == contract.CauseEnvironmentNotReady:
			report.Detail = "waiting for the environment cache to become available"
		case isolated && cancellation == nil && failure.Code == contract.CauseIsolatedBuildUnavailable:
			report.Cause = failure
			w.isolatesBuilds = false
			w.inventory.IsolatedEnvironmentBuilds, w.sentInv = failure.Reason, false
		default:
			report.Cause = environmentFailure(failure, err)
		}
		if report.Cause != nil {
			report.Detail = report.Cause.Reason
			if _, tail := env.InstallerEvidence(err); p.logs && tail != "" {
				w.prepLog = &contract.PreparationLog{PrepareID: p.id, Tail: tail}
			}
		}
		if w.prepFailures == nil {
			w.prepFailures = map[string]contract.EnvironmentPreparation{}
		}
		w.prepFailures[p.key] = report
		reported = report.Cause
	}
	w.mu.Unlock()
	if reported != nil {
		log.Printf("worker: environment %.12q: %s: %s; error: %.1024q", p.key, reported.DetailCode, reported.Reason, environmentErrorText(err))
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

// The builder has no paired footprint. Charge its full grant through
// cancellation and cleanup, both locally and in the queue. Caller holds w.mu.
func (w *worker) sharedBuildRAM() uint64 {
	if p := w.preparation; p != nil && p.limits != nil {
		return p.ram
	}
	return 0
}

// preparationRAM is the uncommitted physical RAM. Every live attempt keeps
// its expected growth allowance. The builder's tree is limited to this room.
// The caller holds w.mu.
func (w *worker) preparationRAM(s contract.Sample, limits *contract.PreparationLimits) uint64 {
	for _, pool := range s.Pools {
		if limits != nil && pool.Name == "ram" {
			pool.InteractiveReserveBytes = limits.ReserveBytes
		}
		if pool.Name != "ram" || pool.BlocksStart() {
			continue
		}
		free, ceiling := pool.FreeBytes-min(pool.FreeBytes, pool.AdmissionReserve()), pool.Ceiling()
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
		if limits != nil {
			ceiling = min(ceiling, limits.GrantBytes)
		}
		return min(free, ceiling)
	}
	return 0
}

// checkPreparation yields only the builder when resources get tight.
// The caller holds w.mu.
func (w *worker) checkPreparation(s contract.Sample, hasRAM bool) {
	if p := w.preparation; p != nil && (hasRAM && w.preparationRAM(s, p.limits) == 0 || s.AtDiskFloor() || s.DiskRoom() < 0) {
		p.cancel(errPreparationPressure)
	}
}
