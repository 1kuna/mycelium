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
	confirmPSI   <-chan time.Time
	unpairedPSI  bool                     // a quiet event arrived unpaired and still needs its own confirmation
	installer    string                   // custody group of the latest installer step
	stalls       map[string]time.Duration // other cgroups' totals at the last pressure event
	stallsAt     time.Time
	noBaseline   bool // no recent totals preceded the latest event
	stallDetail  string
	othersQuiet  bool                  // their stalls alone would not have raised the latest event
	lastRAM      contract.Pool         // latest raw reading, including ones too unpaired to publish
	endedTrees   []contract.AttemptRef // attempts whose tree in the latest reading ended or changed before it applied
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
	var ram contract.Pool
	for _, pool := range sample.Pools {
		if pool.Name == "ram" {
			ram = pool
			break
		}
	}
	phase := p.phase
	if p.registryWait {
		phase = "registry_wait"
	}
	p.stopEvidence = fmt.Sprintf("reason=%s phase=%s admitted_bytes=%d free_bytes=%d reserve_bytes=%d pressure=%t stale=%t attempts=%d others_quiet=%t",
		reason, phase, p.admittedRAM, ram.FreeBytes, ram.AdmissionReserve(), ram.Pressure, sample.MemoryStale || ram.Name == "", len(w.attempts), p.othersQuiet)
	if ram.Pressure || reason == "confirmation_timeout" {
		p.stopEvidence += p.stallDetail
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
			return true
		}
		ram = contract.AddBytes(ram, c.ram)
		return false
	})
	return ram
}

func putCleanupReport(reports map[string]contract.EnvironmentPreparation, key string, pending *env.BuildCleanupPending, elapsed time.Duration, ram uint64) map[string]contract.EnvironmentPreparation {
	cause := &contract.Cause{Operation: "environment", Class: "host", Code: contract.CauseBuildCleanup,
		Reason: "waiting for the isolated installer stop request to return"}
	if pending != nil {
		if returned, err := pending.StopResult(); err != nil {
			cause.DetailCode = contract.BuildCleanupStopFailed
			cause.Reason = "the isolated installer stop did not clear the process tree"
			var failure *contract.CauseError
			if errors.As(err, &failure) && failure.Cause.Code == "custody_unresolved" && failure.Cause.Reason != "" {
				cause.Reason = failure.Cause.Reason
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

// Count custody, including pre-start records recovered before the first
// check-in. A canceled setup holds its slot until its installer exits.
func (w *worker) setupFreeLocked() int {
	return w.setupLimitLocked() - w.setupUsedLocked()
}

func (w *worker) setupUsedLocked() int {
	used := len(w.buildCleanup)
	for _, a := range w.attempts {
		if a.phase == contract.PhaseStaging || a.phase == contract.PhasePreparing {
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
	if w.noRetainedData || r == nil || len(w.buildCleanup) > 0 || w.setupFreeLocked() <= 0 || r.Key != reply.PrepareKey || reply.Off != "" || reply.Leaving ||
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
		PrepareStep: func(spec *contract.ProcessSpec) func() {
			spec.Observe = func(step contract.Process) {
				w.mu.Lock()
				defer w.mu.Unlock()
				p.installer = step.Custody().Group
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
		<-p.done
	}
}

// preparationRAM is the uncommitted physical RAM. Every live attempt keeps
// its expected growth allowance. The builder's tree is limited to this room.
// The caller holds w.mu.
func (w *worker) preparationRAM(s contract.Sample) uint64 {
	room, _ := w.buildHeadroom(s, false)
	return room
}

// Only a running memory-limited build can wait for confirmation. Ignore
// the PSI pulse for that calculation alone, never the reserve or
// remaining growth of other attempts.
func (w *worker) buildHeadroom(s contract.Sample, ignorePulse bool) (uint64, bool) {
	for _, pool := range s.Pools {
		if ignorePulse {
			if !pool.Pressure {
				continue
			}
			pool.Pressure = false
		}
		if pool.Name != "ram" || pool.BlocksStart() {
			continue
		}
		proven := !s.MemoryStale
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
			expected := a.launch.Expected["ram"]
			if reading.Incomplete || a.launch.InteractiveReserveGB > 0 || expected == 0 && reading.Footprint["ram"] == 0 {
				proven = false
			}
			commit, pending := reading.MemoryCharge("ram", max(expected, a.reading.HighWater["ram"]))
			free -= min(free, pending)
			ceiling -= min(ceiling, commit)
		}
		return min(free, ceiling), proven
	}
	return 0, false
}

// checkPreparation yields only the builder when resources get tight.
// The caller holds w.mu.
func (w *worker) checkPreparation(s contract.Sample, hasRAM bool) {
	p := w.preparation
	if p == nil {
		return
	}
	if i := slices.IndexFunc(s.Pools, func(pool contract.Pool) bool { return pool.Name == "ram" }); i >= 0 {
		p.lastRAM = s.Pools[i]
	}
	// A setup tree can exit before its supervisor releases custody, even
	// without a concurrent launch. Its memory may already be counted as free.
	if len(p.endedTrees) != 0 {
		s.Attempts = slices.Clone(s.Attempts)
		for i, r := range s.Attempts {
			if slices.Contains(p.endedTrees, r.Ref) {
				s.Attempts[i].Footprint = nil
			}
		}
	}
	// A probe that crossed a supervisor change can count a running
	// attempt in physical usage without its matching footprint. Keep
	// responding to actual host pressure, and wait for paired evidence
	// before using the attempt commitments to stop a build.
	var reason string
	if p.confirmPSI != nil {
		// Lost room or a renewed alert that reached anyone but the
		// installer ends the grace period. Only a paired probe after the
		// kernel window clears it.
		room, proven := w.buildHeadroom(s, false)
		switch {
		case !hasRAM:
			reason = "missing_confirmation"
		case s.MemoryStale:
			// A launch in progress hides only the attempts' commitments.
			// Act on what the host still shows. Otherwise the deadline
			// already running bounds the wait for a paired reading.
			for _, pool := range s.Pools {
				if pool.Name != "ram" {
					continue
				}
				if pool.FreeBytes <= pool.AdmissionReserve() {
					reason = "reduced_headroom"
				} else if pool.Pressure && !p.othersQuiet {
					reason = "renewed_pressure"
				}
				p.unpairedPSI = p.unpairedPSI || pool.Pressure
			}
		case !proven || room == 0:
			reason = "reduced_headroom"
			if slices.ContainsFunc(s.Pools, func(pool contract.Pool) bool { return pool.Name == "ram" && pool.Pressure }) {
				reason = "renewed_pressure"
				if p.othersQuiet && w.canConfirmPressure(s, p) {
					w.confirmPressure(p)
					return
				}
			}
		case p.unpairedPSI && !w.setupPSIUntil.IsZero():
			// Paired evidence shows room for the event a launch hid.
			w.confirmPressure(p)
			return
		}
		if w.setupPSIUntil.IsZero() {
			p.confirmPSI = nil
		}
	} else if s.MemoryStale {
		if slices.ContainsFunc(s.Pools, func(pool contract.Pool) bool {
			return pool.Name == "ram" && pool.BlocksStart()
		}) {
			reason = "ram"
			if w.canAwaitPairing(s, p) {
				w.confirmPressure(p)
				return
			}
		}
	} else if hasRAM && w.preparationRAM(s) == 0 {
		reason = "ram"
		if w.canConfirmPressure(s, p) {
			w.confirmPressure(p)
			return
		}
	}
	if reason != "" {
		w.interruptPreparation(p, s, reason, errPreparationPressure)
	}
}

// Each pulse needs its own paired confirmation before the deadline, one
// period after its window. The caller holds w.mu.
func (w *worker) confirmPressure(p *preparation) {
	timeout := w.clock.After(w.setupPSIUntil.Sub(w.clock.Now()) + w.period)
	p.confirmPSI, p.unpairedPSI = timeout, false
	go func() {
		select {
		case <-p.ctx.Done():
		case <-timeout:
			w.mu.Lock()
			if p.confirmPSI == timeout && w.preparation == p {
				s := contract.Sample{Pools: []contract.Pool{p.lastRAM}, MemoryStale: w.memoryStaleLocked()}
				w.interruptPreparation(p, s, "confirmation_timeout", errPreparationPressure)
			}
			w.mu.Unlock()
		}
	}()
}

// The host's pressure event also counts the kernel's own page reclaim and
// the installer's stalls. Neither means that running work lacks memory, and
// restarting the installer repeats the writes behind both. Compare what
// every other cgroup lost since the previous event with the stall that
// raises one. An unreadable total proves nothing. Reads cgroup files, so
// call it without w.mu, after the probe that consumed the event.
func (w *worker) attributePressure(s contract.Sample) {
	if !slices.ContainsFunc(s.Pools, func(pool contract.Pool) bool { return pool.Name == "ram" && pool.Pressure }) {
		return
	}
	w.mu.Lock()
	p, installer := w.preparation, ""
	if p != nil {
		installer = p.installer
	}
	w.mu.Unlock()
	reader, ok := w.cfg.Runner.(interface {
		OtherMemoryStalls(group string) (map[string]time.Duration, error)
	})
	if !ok || installer == "" {
		return
	}
	stalls, err := reader.OtherMemoryStalls(installer)
	if err != nil {
		log.Printf("worker: environment %.12q: attribute memory pressure: %v", p.key, err)
		stalls = nil
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	now := w.clock.Now()
	var stalled, largest time.Duration
	for group, total := range stalls {
		delta := max(0, total-p.stalls[group])
		stalled += delta
		largest = max(largest, delta)
	}
	// A missing baseline cannot distinguish cumulative counters from new
	// stalls. Keep cgroup names (which can identify workloads) out of logs.
	switch {
	case stalls == nil:
		p.stallDetail = " stall_interval=unreadable"
	case p.stalls == nil:
		p.stallDetail = " stall_interval=no_baseline"
	default:
		p.stallDetail = fmt.Sprintf(" stall_interval=%s other_stalls=%s largest_stall=%s", now.Sub(p.stallsAt), stalled, largest)
	}
	// Totals older than one whole confirmation, or unreadable last time,
	// cannot tell a neighbor's recent stall from old ones.
	p.noBaseline = p.stalls == nil || now.Sub(p.stallsAt) > contract.LinuxPressureWindow+w.period
	p.othersQuiet = stalls != nil && p.stalls != nil && stalled < contract.LinuxPressureStall
	p.stalls, p.stallsAt = stalls, now
}

// Both ordinary and isolated background installers run with the admitted
// memory limit. Missing evidence or lost room stops either.
func (w *worker) canConfirmPressure(s contract.Sample, p *preparation) bool {
	if p.admittedRAM == 0 || w.inventory.Kind.OS != "linux" || w.cfg.Node.Role == "interactive" || !w.inventory.RetainsData(0) {
		return false
	}
	room, proven := w.buildHeadroom(s, true)
	// The memory limit was all spare RAM at admission. MemAvailable
	// already accounts for the running build. Requiring the whole limit
	// again would stop a build as soon as it used any of its own budget.
	return proven && room > 0
}

// A launch in progress hides how much of its commitment already sits in the
// free reading. Charging it in full can only understate the room, so room left
// after that is enough to wait for a paired reading. A tree that ended during
// the reading may have returned its memory to the free total already, so its
// footprint earns no credit. The wait has one deadline, and only a paired
// reading can clear or renew it. An event without recent totals cannot blame a
// neighbor, but it sets the baseline that judges the next one. Recent neighbor
// stalls or unreadable totals still stop the build. The caller holds w.mu.
func (w *worker) canAwaitPairing(s contract.Sample, p *preparation) bool {
	s.MemoryStale = false
	return p.stalls != nil && (p.noBaseline || p.othersQuiet) && w.canConfirmPressure(s, p)
}
