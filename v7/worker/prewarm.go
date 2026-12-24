package worker

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log"
	"maps"
	"slices"
	"sync"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/env"
	"mycelium/v7/files"
	"mycelium/v7/plan"
)

var errPreparationPressure = errors.New("CPU, RAM or disk headroom needed by running work")
var errBuildRAM = fmt.Errorf("RAM: %w", errPreparationPressure)

type preparation struct {
	key          string
	id           string
	logs         bool
	share        int
	started      time.Time
	ramAt        time.Time // evidence paired with the installer memory limit
	admittedRAM  uint64
	phase        string
	stopEvidence string
	yielded      string // why it was stopped for other work
	alone        bool   // it was stopped for RAM with no other build under way
	disk         contract.BuildDiskWait
	boundedDisk  bool
	tree         contract.Process // the installer step under way
	treeShare    int              // the share that step was started with, or last given
	sharing      sync.Mutex       // held while it is given another
	usedRAM      uint64           // the most its steps were seen to hold
	needRAM      uint64           // what it is reckoned to need, after a try that was stopped
	cpuTree      contract.Process // the step cpuSeconds was read from
	cpuAt        time.Time
	cpuSeconds   float64
	cores        float64 // its use between the last two readings
	running      bool    // inside the installer after disk admission and key acquisition
	registryWait bool
	ctx          context.Context
	cancel       context.CancelCauseFunc
	done         chan struct{}
}

// reckoned is how much RAM p may come to hold: twice what it has held.
func (p *preparation) reckoned() uint64 {
	return max(p.needRAM, contract.AddBytes(p.usedRAM, p.usedRAM))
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
	p.yielded = map[string]string{"ram": "other work needed its RAM", "disk": "the cache volume was nearly full"}[reason]
	if p.alone = reason == "ram" && p.usedRAM > 0 && len(w.preparations) == 1 && w.stoppingLocked() == 0; p.alone {
		p.yielded = fmt.Sprintf("it used %s and needs more RAM than is free here even with no other build under way", gib(p.usedRAM))
	}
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
			w.buildStopped = w.clock.Now()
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
// Builds yield to starts, so they take only the permits starts leave.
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
	return used
}

func (w *worker) applyPreparation(reply contract.CheckinReply) {
	w.mu.Lock()
	defer w.mu.Unlock()
	for key, id := range reply.ReleasePreparations {
		if report, ok := w.prepReports[key]; ok && report.PrepareID == id {
			delete(w.prepReports, key)
			delete(w.buildStops, key)
		}
	}
	for _, p := range w.preparations {
		if share := reply.BuildShares[p.key]; share > 0 && share != p.share {
			p.share = share
			go w.shareBuild(p)
		}
		id, release := reply.ReleasePreparations[p.key]
		if w.noRetainedData || release && id == p.id || reply.Off != "" || reply.Leaving || reply.PrepareInstead == p.key ||
			// A queue one release behind names only the build that takes over.
			reply.PrepareInstead == "" && reply.Recipe == nil && reply.PrepareKey != "" && reply.PrepareKey != p.key {
			w.interruptPreparation(p, w.sample, "offer_withdrawn", context.Canceled)
		}
	}
	r := reply.Recipe
	if w.noRetainedData || r == nil || w.preparations[r.Key] != nil || w.stoppingLocked() > 0 || w.setupFreeLocked() <= len(w.preparations) || r.Key != reply.PrepareKey || reply.Off != "" || reply.Leaving ||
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
	if ram == 0 || report.WaitingForBuildRAM(w.sample, ram) {
		return
	}
	ctx, cancel := context.WithCancelCause(w.ctx)
	p := &preparation{key: r.Key, id: reply.PrepareID, logs: reply.PrepareLogs, share: reply.PrepareDiskWeight,
		phase: "setup", needRAM: contract.AddBytes(w.buildStops[r.Key].used, w.buildStops[r.Key].used), started: w.clock.Now(), ramAt: w.sample.At, admittedRAM: ram, disk: w.sample.BuildDiskReading(), boundedDisk: r.IsolatedImage(),
		ctx: ctx, cancel: cancel, done: make(chan struct{})}
	// A repeated offer can hit the cache before the next disk sample.
	if report.State != contract.EnvironmentReady || report.PrepareID != p.id {
		delete(w.prepReports, p.key)
	}
	if w.preparations == nil {
		w.preparations = map[string]*preparation{}
	}
	w.preparations[p.key] = p
	w.paceBuildsLocked(ram)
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
		Share: p.share, BuildReceipt: receipt,
		PrepareStep: func(spec *contract.ProcessSpec) func() {
			w.mu.Lock()
			share := p.share
			spec.Share = share
			// Where the kernel shares by no weight, only a band sets work apart.
			spec.Background = w.ownerHere || share < contract.Share("production", "low")
			w.mu.Unlock()
			spec.Observe = func(tree contract.Process) {
				w.mu.Lock()
				p.tree, p.treeShare = tree, share
				w.mu.Unlock()
				w.shareBuild(p)
			}
			return func() {}
		},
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
	delete(w.preparations, p.key)
	if ctx.Err() != nil {
		w.buildStopped = finished
		w.requestSample() // what it held is free for whoever it made way for
	}
	stopped := w.buildStops[p.key]
	delete(w.buildStops, p.key)
	if p.stopEvidence != "" {
		defer log.Printf("worker: environment %.12q stop requested: %s cleanup_pending=%t", p.key, p.stopEvidence, pending != nil)
	}
	// Cached activations also carry the original build duration. Report
	// it only when this receipt actually ran the installer.
	if err == nil && receipt() != "" && act.Key == p.key && act.Build > 0 {
		elapsed := act.Build
		w.recordPreparation(p.key, contract.EnvironmentPreparation{State: contract.EnvironmentReady, PrepareID: p.id, BuildElapsed: &elapsed})
		w.requestSample()
	} else if cancellation := context.Cause(ctx); err != nil && (pending == nil || errors.Is(cancellation, errBuildRAM)) && !errors.Is(cancellation, context.Canceled) {
		failure := causeOf(err, contract.CauseEnvironmentBuildFailed)
		// Keep a completed failure when cancellation or cleanup races with it.
		buildFailed := failure.Code == contract.CauseEnvironmentBuildFailed && failure.DetailCode != "" || env.IsInstallerExit(err)
		if !buildFailed && errors.Is(cancellation, context.DeadlineExceeded) && errors.Is(err, cancellation) {
			// The worker's caller ended its lifetime. That is no verdict on
			// the recipe, and any outstanding cleanup still holds its permit.
			retry := w.clock.Now().Add(contract.EnvironmentRetryDelay)
			w.recordPreparation(p.key, contract.EnvironmentPreparation{State: contract.EnvironmentFailed, PrepareID: p.id, RetryAt: &retry,
				Detail: "the worker's deadline ended the environment build; it will be tried again"})
			w.mu.Unlock()
			w.poke()
			return
		}
		headroom := environmentHeadroom(failure, err)
		// Isolated build helpers can report a signal without wrapping cancellation.
		pressureStoppedBuild := errors.Is(cancellation, errPreparationPressure) &&
			(isolated || pending != nil || errors.Is(err, context.Canceled) || errors.Is(err, errPreparationPressure))
		retry := w.clock.Now().Add(contract.EnvironmentRetryDelay)
		report := contract.EnvironmentPreparation{State: contract.EnvironmentFailed, RetryAt: &retry, PrepareID: p.id}
		switch {
		case !buildFailed && pressureStoppedBuild && errors.Is(cancellation, errBuildRAM):
			if w.buildStops == nil {
				w.buildStops = map[string]buildStop{}
			}
			stopped.used, stopped.share = max(stopped.used, p.usedRAM), p.share
			if p.alone {
				stopped.alone = finished
			}
			w.buildStops[p.key] = stopped
			report.RetryAt, report.RetryRAM = nil, &contract.BuildRAMWait{At: p.ramAt} // paceBuildsLocked sets the room
			report.Detail = "waiting for more RAM to retry the build: " + p.yielded
		case !buildFailed && headroom != nil && headroom.Code == contract.CauseMemoryHeadroom:
			report.RetryAt = nil
			report.RetryRAM = &contract.BuildRAMWait{At: p.ramAt, Room: ram}
			report.Detail = "waiting for more RAM for the environment build"
			w.requestSample()
		case failure.LaunchFaultCode() != "":
			report.Cause, report.RetryAt = failure, nil
		case !buildFailed && files.KeptRoom(err):
			report.Detail = "the disk's room is kept for waiting production work"
		case !buildFailed && headroom != nil && headroom.Code == contract.CauseDiskHeadroom:
			reading := p.disk
			reading.Room = files.ReservationRoom(err, reading.Room)
			report.RetryAt, report.RetryDisk = nil, &reading
			report.Detail = "waiting for more space on the environment cache volume"
			w.requestSample()
		case !buildFailed && pressureStoppedBuild:
			report.RetryAt = nil
			report.Detail = "waiting for host or disk headroom to retry the build"
			if p.yielded != "" {
				report.Detail += ": " + p.yielded
			}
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
				w.prepLogs = append(slices.Clip(w.prepLogs), contract.PreparationLog{PrepareID: p.id, Tail: tail})
			}
		}
		w.recordPreparation(p.key, report)
		reported = report.Cause
	}
	w.paceBuildsLocked(w.preparationRAM(w.sample))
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

func (w *worker) stopPreparations() {
	w.mu.Lock()
	builds := slices.Collect(maps.Values(w.preparations))
	w.mu.Unlock()
	for _, p := range builds {
		p.cancel(context.Canceled)
	}
	if len(builds) > 0 {
		done := make([]<-chan struct{}, len(builds))
		for i, p := range builds {
			done[i] = p.done
		}
		w.leaveAfter("an environment build", done...)
	}
}

// stopWait is how long a stop or an update waits for canceled work, however
// much there is. A build on a stalled disk may never return; the next worker
// process clears its folder.
const stopWait = 10 * time.Second

func (w *worker) leaveAfter(what string, done ...<-chan struct{}) {
	limit := w.clock.After(stopWait)
	for _, d := range done {
		select {
		case <-d:
		case <-limit:
			log.Printf("worker: stopping without %s that has not stopped in %s; the next start clears it", what, stopWait)
			return
		}
	}
}

// preparationRAM is the room a new build could take beside those under way,
// whose use is already in the reading. The builder's tree is limited to it. The caller holds w.mu.
func (w *worker) preparationRAM(s contract.Sample) uint64 {
	if slices.ContainsFunc(s.Pools, contract.Pool.BlocksStart) {
		return 0
	}
	mv := w.memoryViewLocked(s)
	return plan.Room(&mv)
}

// buildStop is what is known of a build that was stopped for RAM.
type buildStop struct {
	used  uint64    // the RAM it held
	share int       // that of the job it is for
	alone time.Time // when it last ran short with no other build under way
}

// paceBuildsLocked sets how much RAM each build that was stopped for it waits
// for: room to grow to twice what it held, after room for those under way to do
// the same. So they come back as RAM comes free, not into what the others are
// about to take, and each stop at least doubles what one is reckoned to need. While no build runs, one that
// could get further than last time has its turn: the most urgent, but one that
// ran short even alone goes behind the others, or it would keep stopping them.
// The caller holds w.mu.
func (w *worker) paceBuildsLocked(room uint64) {
	var owed uint64
	for _, p := range w.preparations {
		owed = contract.AddBytes(owed, p.reckoned()-p.usedRAM)
	}
	turn := ""
	if len(w.preparations) == 0 {
		for key, stop := range w.buildStops {
			best := w.buildStops[turn]
			if stop.used < room && (turn == "" || cmp.Or(stop.alone.Compare(best.alone), cmp.Compare(best.share, stop.share), cmp.Compare(key, turn)) < 0) {
				turn = key
			}
		}
	}
	for key, stop := range w.buildStops {
		report := w.prepReports[key]
		if report.RetryRAM == nil {
			continue
		}
		need := contract.AddBytes(owed, contract.AddBytes(stop.used, stop.used))
		if key == turn {
			need = stop.used
		}
		report.RetryRAM = &contract.BuildRAMWait{At: report.RetryRAM.At, Room: need}
		w.prepReports[key] = report
	}
}

// shareBuild gives the step under way its build's present share where the
// kernel weighs work. Elsewhere the next step begins with it.
func (w *worker) shareBuild(p *preparation) {
	p.sharing.Lock()
	defer p.sharing.Unlock()
	w.mu.Lock()
	tree, share, same := p.tree, p.share, p.treeShare == p.share
	p.treeShare = share
	w.mu.Unlock()
	if weighted, ok := tree.(interface{ SetShare(int) error }); ok && !same {
		if err := weighted.SetShare(share); err != nil {
			log.Printf("worker: environment %.12q: share: %v", p.key, err)
		}
	}
}

// readBuilds is the cores the builds used since their last reading. It notes the
// RAM they hold. A build keeps no core from a job, so what it uses counts as free.
func (w *worker) readBuilds(now time.Time) (cores float64) {
	w.mu.Lock()
	trees := map[*preparation]contract.Process{}
	for _, p := range w.preparations {
		if p.tree != nil {
			trees[p] = p.tree
		}
	}
	w.mu.Unlock()
	for p, tree := range trees {
		r, err := tree.Reading()
		if err != nil {
			continue
		}
		w.mu.Lock()
		p.usedRAM = max(p.usedRAM, r.Footprint["ram"])
		if dt := now.Sub(p.cpuAt).Seconds(); p.cpuTree != tree {
			p.cpuTree, p.cpuAt, p.cpuSeconds, p.cores = tree, now, r.CPUSeconds, 0
		} else if dt >= 0.5 { // too short a time measures noise
			p.cores = max(0, r.CPUSeconds-p.cpuSeconds) / dt
			p.cpuAt, p.cpuSeconds = now, r.CPUSeconds
		}
		cores += p.cores
		w.mu.Unlock()
	}
	return cores
}

// checkPreparations has a build give up its room when resources get tight,
// the least urgent first and the newest among equals, because it loses least.
// While RAM goes so fast that it would be gone before that build gave its own
// back, as many stop as leave the others room to grow. If that wasn't enough
// all but the most urgent stop. That one stops only if it is still short with
// the others gone, so whenever a build fits, one gets done. The caller holds
// w.mu.
func (w *worker) checkPreparations(s contract.Sample) {
	i := slices.IndexFunc(s.Pools, func(pool contract.Pool) bool { return pool.Name == "ram" })
	if i < 0 || s.At.Before(w.buildStopped) {
		return
	}
	w.paceBuildsLocked(w.preparationRAM(s))
	// A probe that crossed a supervisor change can count a running
	// attempt in physical usage without its matching footprint. Keep
	// responding to the physical reserve, and wait for paired evidence
	// before using the attempt commitments to stop a build. A running build
	// already holds its room, so an OS hold on new starts doesn't stop it.
	mv := w.memoryViewLocked(s)
	first, now, running := w.ramYield.IsZero(), w.clock.Now(), 0
	var held, reckoned uint64
	for _, p := range w.preparations {
		if p.ctx.Err() == nil {
			running++
			held, reckoned = contract.AddBytes(held, p.usedRAM), contract.AddBytes(reckoned, p.reckoned())
		}
	}
	short, room := s.Pools[i].AtAdmissionReserve(), plan.Room(&mv)
	soon := !short && !s.MemoryStale && room > 0 && running > 1 && float64(room) <= w.ramFalls*yieldTime.Seconds()
	if !short && !soon && (s.MemoryStale || room > 0) {
		w.ramYield = time.Time{}
		return
	}
	if !first && now.Sub(w.ramYield) < yieldTime && (running < len(w.preparations) || w.stoppingLocked() > 0) {
		return // the RAM of those that stopped is on its way
	}
	if running == 0 {
		return
	}
	w.ramYield = now
	for {
		p := w.firstToYield(func(*preparation) bool { return true })
		w.interruptPreparation(p, s, "ram", errBuildRAM)
		reckoned, running = reckoned-p.reckoned(), running-1
		if running <= 1 || first && (!soon || reckoned <= contract.AddBytes(held, room)) {
			return
		}
	}
}

// yieldTime is long enough for a stopped build's processes to end. Clearing its
// folder, which holds no RAM, can take longer.
const yieldTime = time.Second

// buildWait bounds how long builds that are giving their RAM back can spare a
// job from the memory rule, so one that won't stop doesn't switch the rule off.
const buildWait = 5 * time.Second

// buildsGiveWay says whether builds may still give back the RAM that s lacks:
// one is running or stopping, or the last had yet to exit when s was taken.
// checkPreparations stops them. The caller holds w.mu.
func (w *worker) buildsGiveWay(s contract.Sample) bool {
	if len(w.preparations) == 0 && w.stoppingLocked() == 0 && !s.At.Before(w.buildStopped) {
		return false
	}
	now := w.clock.Now()
	if w.jobsSpared.IsZero() {
		w.jobsSpared = now
	}
	return now.Sub(w.jobsSpared) < buildWait
}

// firstToYield is the least urgent build, and the newest among equals, of
// those that match and have not been told to stop. The caller holds w.mu.
func (w *worker) firstToYield(match func(*preparation) bool) *preparation {
	var first *preparation
	for _, p := range w.preparations {
		if p.ctx.Err() == nil && match(p) && (first == nil || cmp.Or(cmp.Compare(first.share, p.share), p.started.Compare(first.started), cmp.Compare(p.key, first.key)) > 0) {
			first = p
		}
	}
	return first
}
