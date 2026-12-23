package worker

import (
	"context"
	"errors"
	"fmt"
	"log"
	"maps"
	"slices"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/env"
	"mycelium/v7/files"
	"mycelium/v7/plan"
)

var errPreparationPressure = errors.New("CPU, RAM or disk headroom needed by running work")

type preparation struct {
	key          string
	id           string
	logs         bool
	diskWeight   int
	started      time.Time
	ramAt        time.Time // evidence paired with the installer memory limit
	admittedRAM  uint64
	phase        string
	stopEvidence string
	disk         contract.BuildDiskWait
	boundedDisk  bool
	running      bool // inside the installer after disk admission and key acquisition
	registryWait bool
	ctx          context.Context
	cancel       context.CancelCauseFunc
	done         chan struct{}
}

// Capture the first stop request under w.mu. Later probes and cleanup can
// change both the active phase and the pressure evidence before Prepare returns.
func (w *worker) interruptPreparation(p *preparation, sample contract.Sample, reason string, cause error) {
	if p.ctx.Err() != nil {
		return
	}
	phase := p.phase
	if p.registryWait {
		phase = "registry_wait"
	}
	mv := w.memoryViewLocked(sample)
	p.stopEvidence = fmt.Sprintf("reason=%s phase=%s admitted_bytes=%d %s", reason, phase, p.admittedRAM, ramEvidence(&mv))
	p.cancel(cause)
}

type preparationCleanup struct {
	id      string
	ram     uint64
	since   time.Time
	pending *env.BuildCleanupPending
}

// A canceled prewarm has no attempt to carry its reservation. Drop it
// only after both stop and exit. Settled consumes the exit receipt, so
// remove settled entries in the same critical section. Caller holds w.mu.
func (w *worker) cleanupRAMLocked() uint64 {
	var ram uint64
	w.buildCleanup = slices.DeleteFunc(w.buildCleanup, func(c preparationCleanup) bool {
		if c.pending.Settled() {
			return true
		}
		if c.pending.Stuck() {
			return false // it can't grow, and the host reading has what it holds
		}
		ram = contract.AddBytes(ram, c.ram)
		return false
	})
	return ram
}

// stoppingLocked counts canceled installers that may still be running. One the
// kernel has yet to let go holds no permit and keeps out no other build.
// Caller holds w.mu.
func (w *worker) stoppingLocked() int {
	n := 0
	for _, c := range w.buildCleanup {
		if !c.pending.Stuck() {
			n++
		}
	}
	return n
}

func putCleanupReport(reports map[string]contract.EnvironmentPreparation, key string, pending *env.BuildCleanupPending, elapsed time.Duration, ram uint64) map[string]contract.EnvironmentPreparation {
	cause := &contract.Cause{Operation: "environment", Class: "host", Code: contract.CauseBuildCleanup,
		Reason: "waiting for the isolated installer stop request to return"}
	if pending != nil {
		if returned, err := pending.StopResult(); err != nil {
			cause.DetailCode = contract.BuildCleanupStopFailed
			cause.Reason = "the isolated installer stop did not clear the process tree"
			if pending.Stuck() {
				// It ends by itself; there is nothing for an operator to do.
				cause.DetailCode, cause.Reason = "", env.StuckInstaller
			}
		} else if returned {
			cause.Reason = "the isolated installer stop request returned; waiting for process exit"
		}
	}
	if reports == nil {
		reports = make(map[string]contract.EnvironmentPreparation)
	}
	reports[key] = contract.EnvironmentPreparation{State: contract.EnvironmentBuilding, Cause: cause,
		Detail: cause.Reason, CleanupElapsed: elapsed, CleanupRAM: ram}
	return reports
}

// The folder an earlier worker process left behind. Its memory is already in the
// host reading, so it holds back no other work.
func putLeftoverReport(reports map[string]contract.EnvironmentPreparation, l env.Leftover, now time.Time) map[string]contract.EnvironmentPreparation {
	if reports == nil {
		reports = make(map[string]contract.EnvironmentPreparation)
	}
	reports["leftover/"+l.Name] = contract.EnvironmentPreparation{State: contract.EnvironmentBuilding, Detail: l.Reason, CleanupElapsed: now.Sub(l.Since),
		Cause: &contract.Cause{Operation: "environment", Class: "host", Code: contract.CauseBuildCleanup, Reason: l.Reason}}
	return reports
}

// Count custody, including pre-start records recovered before the first
// check-in. A canceled setup holds its slot until its installer exits.
func (w *worker) setupFreeLocked() int {
	return w.setupLimitLocked() - w.setupUsedLocked()
}

func (w *worker) setupUsedLocked() int {
	used := w.stoppingLocked()
	for _, a := range w.attempts {
		if (a.phase == contract.PhaseStaging || a.phase == contract.PhasePreparing) && !a.stuck() {
			used++
		}
	}
	if w.preparation != nil {
		used++
	}
	return used
}

func (w *worker) applyPreparation(reply contract.CheckinReply) {
	w.mu.Lock()
	defer w.mu.Unlock()
	for key, id := range reply.ReleasePreparations {
		if report, ok := w.prepReports[key]; ok && report.PrepareID == id {
			delete(w.prepReports, key)
		}
	}
	if p := w.preparation; p != nil {
		id, release := reply.ReleasePreparations[p.key]
		if w.noRetainedData || release && id == p.id || reply.Off != "" || reply.Leaving ||
			reply.PrepareKey != "" && reply.PrepareKey != p.key {
			w.interruptPreparation(p, w.sample, "offer_withdrawn", context.Canceled)
		}
		return
	}
	r := reply.Recipe
	if w.noRetainedData || r == nil || w.stoppingLocked() > 0 || w.setupFreeLocked() <= 0 || r.Key != reply.PrepareKey || reply.Off != "" || reply.Leaving ||
		(r.LockedWheels() || r.IsolatedImage()) && !w.wheelImagesReadyLocked() ||
		r.IsolatedImage() && !w.isolatesBuilds {
		return
	}
	report := w.prepReports[r.Key]
	// Charged failures need a new receipt. Improved room can make a
	// new offer eligible, but cannot revive a failed offer.
	if report.Cause != nil && report.PrepareID != "" && report.PrepareID == reply.PrepareID ||
		report.RetryDisk != nil && w.diskFailed || report.WaitingToRetry(w.clock.Now(), w.sample) {
		return
	}
	if w.memoryStaleLocked() {
		// Recheck the receipt after the sampler completes a paired reading.
		// A delayed reply can arrive while the worker replaces its evidence.
		w.refreshRAM = true
		if w.memoryProbes == 0 {
			w.requestSample()
		}
		return
	}
	ram := w.preparationRAM(w.sample)
	if ram == 0 || w.sample.FreeCPUs < 1 ||
		report.WaitingForBuildRAM(w.sample, ram) {
		return
	}
	ctx, cancel := context.WithCancelCause(w.ctx)
	p := &preparation{key: r.Key, id: reply.PrepareID, logs: reply.PrepareLogs, diskWeight: reply.PrepareDiskWeight,
		phase: "setup", started: w.clock.Now(), ramAt: w.sample.At, admittedRAM: ram, disk: w.sample.BuildDiskReading(), boundedDisk: r.IsolatedImage(),
		ctx: ctx, cancel: cancel, done: make(chan struct{})}
	// Only one offer can be outstanding. Forget an unreported success
	// after eviction when a different offer replaces it.
	maps.DeleteFunc(w.prepReports, func(key string, r contract.EnvironmentPreparation) bool {
		return r.State == contract.EnvironmentReady && (key != p.key || r.PrepareID != p.id)
	})
	// A repeated offer can hit the cache before the next disk sample.
	if report.State != contract.EnvironmentReady || report.PrepareID != p.id {
		delete(w.prepReports, p.key)
	}
	w.preparation = p
	go w.buildEnvironment(ctx, p, *r, ram)
}

func (w *worker) buildEnvironment(ctx context.Context, p *preparation, recipe contract.EnvironmentRecipe, ram uint64) {
	defer close(p.done)
	defer p.cancel(context.Canceled)
	isolated := recipe.IsolatedImage()
	var installed, registryDelay bool
	receipt := func() string {
		if installed && !registryDelay && ctx.Err() == nil {
			return p.id
		}
		return ""
	}
	act, err := w.cfg.Envs.Prepare(ctx, contract.EnvRequest{Recipe: recipe, BackgroundRAM: ram, OOMScoreAdj: 1000,
		DiskWeight: p.diskWeight, BuildReceipt: receipt,
		BuildPhase: func(phase string) {
			w.mu.Lock()
			p.phase = phase
			w.mu.Unlock()
		},
		BuildRunning: func(running bool) {
			w.mu.Lock()
			installed = installed || running
			p.running = running
			w.mu.Unlock()
			if running {
				w.poke()
			}
		},
		BuildRegistryWait: func(waiting bool) {
			w.mu.Lock()
			registryDelay = registryDelay || waiting
			p.registryWait = waiting
			w.mu.Unlock()
			w.poke()
		},
	})
	finished := w.clock.Now()
	if err == nil {
		w.cfg.Envs.Release(act.Key)
	}
	var reported *contract.Cause
	w.mu.Lock()
	var pending *env.BuildCleanupPending
	if errors.As(err, &pending) {
		pending.FinishStage(w.ctx, w.clock, w.period)
		w.buildCleanup = append(w.buildCleanup, preparationCleanup{p.id, ram, w.clock.Now(), pending})
	}
	w.preparation = nil
	if p.stopEvidence != "" {
		defer log.Printf("worker: environment %.12q stop requested: %s cleanup_pending=%t", p.key, p.stopEvidence, pending != nil)
	}
	// Cached activations also carry the original build duration. Report
	// it only when this receipt actually ran the installer.
	if err == nil && receipt() != "" && act.Key == p.key && act.Build > 0 {
		elapsed := act.Build
		w.recordPreparation(p.key, contract.EnvironmentPreparation{State: contract.EnvironmentReady, PrepareID: p.id, BuildElapsed: &elapsed})
		w.requestSample()
	} else if cancellation := context.Cause(ctx); err != nil && pending == nil && !errors.Is(cancellation, context.Canceled) {
		failure := causeOf(err, contract.CauseEnvironmentBuildFailed)
		// Keep a completed failure when cancellation or cleanup races with it.
		buildFailed := failure.Code == contract.CauseEnvironmentBuildFailed && failure.DetailCode != "" || env.IsInstallerExit(err)
		if !buildFailed && errors.Is(cancellation, context.DeadlineExceeded) && errors.Is(err, cancellation) {
			// The worker's caller ended its lifetime. That is no verdict on
			// the recipe, and any outstanding cleanup still holds its permit.
			w.mu.Unlock()
			w.poke()
			return
		}
		headroom := environmentHeadroom(failure, err)
		// Isolated build helpers can report a signal without wrapping cancellation.
		pressureStoppedBuild := errors.Is(cancellation, errPreparationPressure) &&
			(isolated || errors.Is(err, context.Canceled) || errors.Is(err, errPreparationPressure))
		retry := w.clock.Now().Add(contract.EnvironmentRetryDelay)
		report := contract.EnvironmentPreparation{State: contract.EnvironmentFailed, RetryAt: &retry, PrepareID: p.id}
		switch {
		case !buildFailed && headroom != nil && headroom.Code == contract.CauseMemoryHeadroom:
			report.RetryAt = nil
			report.RetryRAM = &contract.BuildRAMWait{At: p.ramAt, Room: ram}
			report.Detail = "waiting for more RAM for the environment build"
			w.requestSample()
		case failure.LaunchFaultCode() != "":
			report.Cause, report.RetryAt = failure, nil
		case !buildFailed && headroom != nil && headroom.Code == contract.CauseDiskHeadroom:
			reading := p.disk
			reading.Room = files.ReservationRoom(err, reading.Room)
			report.RetryAt, report.RetryDisk = nil, &reading
			report.Detail = "waiting for more space on the environment cache volume"
			w.requestSample()
		case !buildFailed && pressureStoppedBuild:
			report.RetryAt = nil
			report.Detail = "waiting for host or disk headroom to retry the build"
		case failure.Code == contract.CauseEnvironmentNotReady:
			report.Detail = "waiting for the environment cache to become available"
		case isolated && cancellation == nil && failure.Code == contract.CauseIsolatedBuildUnavailable:
			report.Cause, report.RetryAt = failure, nil
			w.withdrawIsolatedBuildsLocked(failure.Reason)
		default:
			report.Cause = environmentFailure(failure, err)
			if report.Cause.DetailCode == contract.BuildDiagnosticLockVersion {
				report.Cause.BuildRepair = true
			}
		}
		if report.Cause.BuildDiskReservationGrew() {
			// The larger reservation, published with the next evidence,
			// determines whether another build fits.
			report.RetryAt = nil
			w.requestSample()
		}
		if report.Cause != nil {
			if !p.started.IsZero() && !finished.Before(p.started) {
				elapsed := finished.Sub(p.started)
				report.BuildElapsed = &elapsed
			}
			report.Detail = report.Cause.Reason
			if detail := report.Cause.BuildRepairDetail(); detail != "" {
				report.RetryAt, report.Detail = nil, detail
			}
			// Ordinary installers can report disk exhaustion only in their
			// output. Keep the failed verdict. Replace the retry timer if
			// a paired reading taken during the build confirms a full cache
			// volume. An isolated prefix has its own separate disk limit.
			if !isolated && report.Cause.DetailCode == contract.BuildDiagnosticDiskLimit &&
				w.cacheVolumeFullSince(p.disk.At) {
				reading := w.sample.BuildDiskReading()
				report.RetryAt, report.RetryDisk = nil, &reading
				report.Detail += ". Waiting for space on the environment cache volume."
				w.requestSample()
			}
			if _, tail := env.InstallerEvidence(err); p.logs && tail != "" {
				w.prepLog = &contract.PreparationLog{PrepareID: p.id, Tail: tail}
			}
		}
		w.recordPreparation(p.key, report)
		reported = report.Cause
	}
	w.mu.Unlock()
	if pending != nil {
		// Publish a stop failure promptly. Check-in retains the reservation
		// until both the stop and exit receipts have arrived.
		go func() {
			select {
			case <-w.ctx.Done():
			case <-pending.KillReturned:
				w.poke()
			}
		}()
	}
	if reported != nil {
		log.Printf("worker: environment %.12q: %s: %s; error: %.1024q", p.key, reported.DetailCode, reported.Reason, environmentErrorText(err))
	}
	w.poke()
}

func (w *worker) recordPreparation(key string, report contract.EnvironmentPreparation) {
	if w.prepReports == nil {
		w.prepReports = map[string]contract.EnvironmentPreparation{}
	}
	w.prepReports[key] = report
}

// On a session handoff the old installer may have published its image
// without reporting success. Recover the receipt in the same disk scan.
func (w *worker) readyInventory(inv contract.Inventory, recoverBuilds bool) ([]string, map[string]contract.EnvironmentPreparation) {
	if cache, ok := w.cfg.Envs.(interface {
		ReadyWithBuilds(contract.Inventory, map[string]contract.EnvironmentPreparation) []string
	}); ok && recoverBuilds {
		builds := make(map[string]contract.EnvironmentPreparation)
		return cache.ReadyWithBuilds(inv, builds), builds
	}
	return w.cfg.Envs.Ready(inv), nil
}

// The caller holds w.mu. Only the cache volume's physical floor is
// evidence here. The installer's own reservation can consume all the
// reported room and disappear when the installer exits.
func (w *worker) cacheVolumeFullSince(at time.Time) bool {
	s := w.sample
	return !w.diskFailed && !s.DiskStale && s.DiskAt.After(at) && slices.ContainsFunc(s.Disk, func(v contract.DiskVolume) bool {
		return v.CacheRoot && !v.WritesUnpaired && v.TotalBytes > 0 && v.FreeBytes <= files.Floor(v.TotalBytes)
	})
}

func (w *worker) withdrawIsolatedBuildsLocked(reason string) {
	w.isolatesBuilds = false
	w.inventory.IsolatedEnvironmentBuilds, w.sentInv = reason, false
}

func (w *worker) stopPreparation() {
	w.mu.Lock()
	p := w.preparation
	w.mu.Unlock()
	if p != nil {
		p.cancel(context.Canceled)
		w.leaveAfter(p.done, "an environment build")
	}
}

// stopWait is how long a stop or an update waits for a canceled build. One on
// a stalled disk may never return; the next worker process clears its folder.
const stopWait = 10 * time.Second

func (w *worker) leaveAfter(done <-chan struct{}, what string) {
	select {
	case <-done:
	case <-w.clock.After(stopWait):
		log.Printf("worker: stopping without %s that has not stopped in %s; the next start clears it", what, stopWait)
	}
}

// preparationRAM is the room a new build could take. The builder's tree is
// limited to it. The caller holds w.mu.
func (w *worker) preparationRAM(s contract.Sample) uint64 {
	if slices.ContainsFunc(s.Pools, contract.Pool.BlocksStart) {
		return 0
	}
	mv := w.memoryViewLocked(s)
	return plan.Room(&mv)
}

// checkPreparation yields only the builder when resources get tight.
// The caller holds w.mu.
func (w *worker) checkPreparation(s contract.Sample) {
	p := w.preparation
	i := slices.IndexFunc(s.Pools, func(pool contract.Pool) bool { return pool.Name == "ram" })
	if p == nil || i < 0 {
		return
	}
	// A probe that crossed a supervisor change can count a running
	// attempt in physical usage without its matching footprint. Keep
	// responding to the physical reserve, and wait for paired evidence
	// before using the attempt commitments to stop a build. A running build
	// already holds its room, so an OS hold on new starts doesn't stop it.
	mv := w.memoryViewLocked(s)
	if s.Pools[i].AtAdmissionReserve() || !s.MemoryStale && plan.Room(&mv) == 0 {
		w.interruptPreparation(p, s, "ram", errPreparationPressure)
	}
}
