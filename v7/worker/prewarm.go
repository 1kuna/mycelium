package worker

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log"
	"maps"
	"slices"
	"strings"
	"sync"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/env"
	"mycelium/v7/files"
	"mycelium/v7/room"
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
	reservedRAM  bool
	footprint    uint64
	footprintAt  time.Time
	phase        string
	stopEvidence string
	yielded      string // why it was stopped for other work
	disk         contract.BuildDiskWait
	boundedDisk  bool
	tree         contract.Process      // the installer step under way
	treeShare    int                   // the share that step was started with, or last given
	sharing      sync.Mutex            // held while it is given another
	usedRAM      uint64                // the most its steps were seen to hold
	shortRAM     uint64                // the ShortRAM its last try ended with
	lastShort    contract.BuildRAMWait // of its last try
	stoppedAt    uint64                // the probeGeneration when it was stopped
	cpuTree      contract.Process      // the step cpuSeconds was read from
	cpuAt        time.Time
	cpuSeconds   float64
	cores        float64 // its use between the last two readings
	running      bool    // inside the installer after disk admission and key acquisition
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
	p.stopEvidence = fmt.Sprintf("reason=%s phase=%s admitted_bytes=%d %s", reason, phase, p.admittedRAM, w.ramEvidence(&mv))
	p.yielded = map[string]string{"ram": "other work needed its RAM", "disk": "the cache volume was nearly full"}[reason]
	p.cancel(cause)
}

type preparationCleanup struct {
	id       string
	reserved bool
	ram      uint64
	since    time.Time
	pending  *env.BuildCleanupPending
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
		if c.pending.Stuck() && !c.reserved {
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

// These stops still hold their original reservation or are already in the host
// reading. The cleanup report does not reserve their memory a second time.
func putLeftoverReport(reports map[string]contract.EnvironmentPreparation, l env.Leftover, now time.Time) map[string]contract.EnvironmentPreparation {
	if reports == nil {
		reports = make(map[string]contract.EnvironmentPreparation)
	}
	cause := &contract.Cause{Operation: "environment", Class: "host", Code: contract.CauseBuildCleanup, Reason: l.Reason}
	if l.NeedsOperator {
		cause.DetailCode = contract.BuildCleanupStopFailed
	}
	reports["leftover/"+l.Name] = contract.EnvironmentPreparation{State: contract.EnvironmentBuilding,
		Detail: l.Reason, CleanupElapsed: now.Sub(l.Since), Cause: cause}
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
		report, ok := w.prepReports[key]
		if ok && report.PrepareID == id {
			delete(w.prepReports, key)
		} else if !ok && w.preparations[key] == nil && id != "" {
			// The queue may withdraw an offer whose reply never arrived.
			w.recordPreparation(key, contract.EnvironmentPreparation{State: contract.EnvironmentFailed, PrepareID: id})
			w.poke()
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
	if r == nil || r.Key != reply.PrepareKey || w.preparations[r.Key] != nil {
		return
	}
	report := w.prepReports[r.Key]
	if reply.PrepareRAM > 0 && report.PrepareID == reply.PrepareID {
		return // this exact offer already ended or was refused
	}
	refuse := func() {
		if reply.PrepareRAM > 0 {
			w.recordPreparation(r.Key, contract.EnvironmentPreparation{
				State: contract.EnvironmentFailed, PrepareID: reply.PrepareID,
				RetryAt: report.RetryAt, RetryDisk: report.RetryDisk,
			})
			w.poke()
		}
	}
	if w.noRetainedData || w.stoppingLocked() > 0 || w.buildLeft != nil || w.setupFreeLocked() <= len(w.preparations) || reply.Off != "" || reply.Leaving ||
		(r.LockedWheels() || r.IsolatedImage()) && !w.wheelImagesReadyLocked() || r.IsolatedImage() && !w.isolatesBuilds {
		refuse()
		return
	}
	limitHit := report.LimitHit
	if reply.PrepareRAM > 0 {
		report.RetryRAM = nil
	}
	if report.Cause != nil && report.PrepareID != "" && report.PrepareID == reply.PrepareID ||
		report.RetryDisk != nil && w.diskFailed || report.WaitingToRetry(w.clock.Now(), w.sample) {
		refuse()
		return
	}
	if w.memoryStaleLocked() {
		w.refreshRAM = true
		if w.memoryProbes == 0 {
			w.requestSample()
		}
		refuse()
		return
	}
	ram := w.preparationRAM(w.sample, reply.PrepareRAM > 0)
	if reply.PrepareRAM > 0 {
		if reply.PrepareRAM > ram || reply.PrepareRAM <= limitHit ||
			slices.ContainsFunc(slices.Collect(maps.Values(w.preparations)), func(p *preparation) bool { return !p.reservedRAM }) {
			refuse()
			return
		}
		ram = reply.PrepareRAM
	} else if ram == 0 || report.WaitingForBuildRAM(w.sample, ram) {
		return
	}
	ctx, cancel := context.WithCancelCause(w.ctx)
	p := &preparation{key: r.Key, id: reply.PrepareID, logs: reply.PrepareLogs, share: reply.PrepareDiskWeight,
		phase: "setup", started: w.clock.Now(), ramAt: w.sample.At, admittedRAM: ram, reservedRAM: reply.PrepareRAM > 0, shortRAM: report.ShortRAM, disk: w.sample.BuildDiskReading(), boundedDisk: r.IsolatedImage(),
		ctx: ctx, cancel: cancel, done: make(chan struct{})}
	// A repeated offer can hit the cache before the next disk sample.
	if report.State != contract.EnvironmentReady || report.PrepareID != p.id {
		delete(w.prepReports, p.key)
	}
	if w.preparations == nil {
		w.preparations = map[string]*preparation{}
	}
	if report.RetryRAM != nil {
		p.lastShort = *report.RetryRAM
	}
	w.preparations[p.key] = p
	if p.reservedRAM {
		w.probeGeneration++
	}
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
	w.mu.Lock()
	first := p.share
	w.mu.Unlock()
	act, err := w.cfg.Envs.Prepare(ctx, contract.EnvRequest{Recipe: recipe, BackgroundRAM: ram, OOMScoreAdj: 1000, Share: first, BuildReceipt: receipt, PrivateOutput: !p.logs,
		PrepareStep: func(spec *contract.ProcessSpec) func() {
			w.mu.Lock()
			share := p.share
			spec.Share = share
			// Where the kernel shares by no weight, only a band sets work apart.
			spec.Background = w.ownerHere || share < contract.Share("production", "low")
			w.mu.Unlock()
			var step contract.Process
			spec.Observe = func(tree contract.Process) {
				w.mu.Lock()
				step = tree
				p.tree, p.treeShare = tree, share
				if p.reservedRAM {
					p.footprintAt = time.Time{}
					w.probeGeneration++
				}
				w.mu.Unlock()
				w.shareBuild(p)
			}
			return func() {
				w.mu.Lock()
				defer w.mu.Unlock()
				if p.tree == step && step != nil && p.reservedRAM {
					p.tree, p.footprintAt = nil, time.Time{}
					w.probeGeneration++
				}
			}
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
	w.cfg.Envs.Release(act.HeldKeys...)
	var reported *contract.Cause
	w.mu.Lock()
	var pending *env.BuildCleanupPending
	if errors.As(err, &pending) {
		pending.FinishStage(w.ctx, w.clock, w.period)
		w.buildCleanup = append(w.buildCleanup, preparationCleanup{id: p.id, reserved: p.reservedRAM, ram: ram, since: w.clock.Now(), pending: pending})
	}
	delete(w.preparations, p.key)
	if p.reservedRAM {
		w.probeGeneration++
	}
	if ctx.Err() != nil {
		w.buildStopped = finished
		w.requestSample() // what it held is free for whoever it made way for
	}
	if p.stopEvidence != "" {
		defer log.Printf("worker: environment %.12q stop requested: %s cleanup_pending=%t", p.key, p.stopEvidence, pending != nil)
	}
	// Cached activations also carry the original build duration. Report
	// it only when this receipt actually ran the installer.
	if err == nil && receipt() != "" && act.Key == p.key && act.Build > 0 {
		elapsed := act.Build
		report := contract.EnvironmentPreparation{State: contract.EnvironmentReady, PrepareID: p.id, BuildElapsed: &elapsed, PeakRAM: max(p.usedRAM, act.BuildPeakRAM)}
		if p.reservedRAM {
			report.ReservedRAM = ram
		}
		w.recordPreparation(p.key, report)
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
		case p.reservedRAM && env.BuildLimitHit(err):
			report.RetryAt, report.LimitHit = nil, ram
			report.Detail = "waiting for room above the installer RAM limit it hit"
		case p.reservedRAM && !buildFailed && (pressureStoppedBuild || headroom != nil && headroom.Code == contract.CauseMemoryHeadroom):
			report.RetryAt = nil
			report.Detail = "waiting for host memory pressure to clear"
		case !buildFailed && pressureStoppedBuild && errors.Is(cancellation, errBuildRAM):
			// A footprint alone is weak evidence of what the installer needs.
			shortOfRAM(&report, p, max(p.shortRAM, min(p.usedRAM, p.admittedRAM/2)))
			report.Detail = "waiting for more RAM to retry the build: " + p.yielded
		case !buildFailed && headroom != nil && headroom.Code == contract.CauseMemoryHeadroom:
			shortOfRAM(&report, p, ram)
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
			report.Cause = environmentFailure(failure, err, p.logs)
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
	} else if p.reservedRAM {
		// Includes a ranked stop, a cache hit, and an installer whose
		// cleanup is still reported separately under this exact receipt.
		w.recordPreparation(p.key, contract.EnvironmentPreparation{State: contract.EnvironmentFailed, PrepareID: p.id})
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
		detail := ""
		if p.logs {
			detail = environmentErrorText(err)
		}
		log.Printf("worker: environment %.12q: %s: %s; error: %.1024q", p.key, reported.DetailCode, reported.Reason, detail)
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

// keptEnvironments names what a machine that keeps no job's files can reuse.
// Its checks belong to the attempts that ran them.
func (w *worker) keptEnvironments(inv contract.Inventory) []string {
	return slices.DeleteFunc(slices.Clone(w.cfg.Envs.Ready(inv)), func(key string) bool {
		return strings.HasPrefix(key, "qualified:") || strings.HasPrefix(key, "check_failed:")
	})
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
func (w *worker) preparationRAM(s contract.Sample, reserved bool) uint64 {
	if slices.ContainsFunc(s.Pools, contract.Pool.BlocksStart) {
		return 0
	}
	mv := w.memoryViewLocked(s)
	if reserved {
		return room.BuildRAM(&mv, w.clock.Now())
	}
	return room.RAM(&mv, w.clock.Now())
}

// shortOfRAM has p's build wait for more room than it ran short with.
func shortOfRAM(report *contract.EnvironmentPreparation, p *preparation, room uint64) {
	wait := p.lastShort
	wait.At, wait.Room, wait.Most = p.ramAt, room, max(wait.Most, p.usedRAM)
	report.RetryAt, report.RetryRAM, report.ShortRAM = nil, &wait, room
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
func (w *worker) readBuilds(now time.Time) (cores float64, footprints map[*preparation]buildFootprint) {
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
		p.usedRAM = max(p.usedRAM, r.Footprint["ram"], r.HighWater["ram"])
		if p.reservedRAM && !r.Incomplete {
			if footprints == nil {
				footprints = make(map[*preparation]buildFootprint)
			}
			footprints[p] = buildFootprint{tree, r.Footprint["ram"]}
		}
		if dt := now.Sub(p.cpuAt).Seconds(); p.cpuTree != tree {
			p.cpuTree, p.cpuAt, p.cpuSeconds, p.cores = tree, now, r.CPUSeconds, 0
		} else if dt >= 0.5 { // too short a time measures noise
			p.cores = max(0, r.CPUSeconds-p.cpuSeconds) / dt
			p.cpuAt, p.cpuSeconds = now, r.CPUSeconds
		}
		cores += p.cores
		w.mu.Unlock()
	}
	return cores, footprints
}

type buildFootprint struct {
	tree  contract.Process
	bytes uint64
}

func (p *preparation) footprintIn(s contract.Sample) uint64 {
	if !s.MemoryStale && !p.footprintAt.IsZero() && p.footprintAt.Equal(s.At) {
		return p.footprint
	}
	return 0
}

// checkPreparations stops the least urgent, newest build first. If measured
// RAM is falling fast, it can stop more than one before the reserve is reached.
// The caller holds w.mu.
func (w *worker) checkPreparations(s contract.Sample) {
	i := slices.IndexFunc(s.Pools, func(pool contract.Pool) bool { return pool.Name == "ram" })
	if i < 0 || s.At.Before(w.buildStopped) {
		return
	}
	if p := w.buildLeft; p != nil && w.preparations[p.key] == nil && w.stoppingLocked() == 0 && !s.MemoryStale {
		// It ran short with all it began with, unless less is there now that it
		// has gone: then something else took the rest. So may a job have that
		// ended meanwhile.
		if report := w.prepReports[p.key]; report.RetryRAM != nil && p.stoppedAt == w.probeGeneration {
			// Another program can come or go just then. So it takes two tries in
			// a row in which the build held the same part of its room, however
			// well its footprint reads.
			had, last, room := p.admittedRAM, p.lastShort, report.ShortRAM
			if left := w.preparationRAM(s, false); left < had/10*9 { // readings wander less than that
				had = left
			}
			held := min(p.usedRAM, had)
			if a, b := float64(held)*float64(last.Once), float64(last.Held)*float64(had); min(a, b) > 0.9*max(a, b) {
				room = max(room, min(had, last.Once))
			}
			p.lastShort.Once, p.lastShort.Held = had, held
			shortOfRAM(&report, p, room)
			w.prepReports[p.key] = report
		}
		w.buildLeft = nil
	}
	ram := s.Pools[i]
	physical := ram.FreeBytes - min(ram.FreeBytes, ram.AdmissionReserve())
	physicalShort := physical == 0
	physicalSoon := !s.MemoryStale && !physicalShort && float64(physical) <= w.ramFalls*(yieldTime+contract.MemoryPeriod).Seconds()
	first, now := w.ramYield.IsZero(), w.clock.Now()
	var legacy int
	for _, p := range w.preparations {
		if !p.reservedRAM && p.ctx.Err() == nil {
			legacy++
		}
	}
	var legacyRoom uint64
	if legacy > 0 && !s.MemoryStale {
		mv := w.memoryViewLocked(s)
		legacyRoom = room.RAM(&mv, now)
	}
	legacySoon := legacy > 1 && legacyRoom > 0 && float64(legacyRoom) <= w.ramFalls*yieldTime.Seconds()
	eligible := func(p *preparation) bool {
		if p.reservedRAM {
			return physicalShort || ram.Pressure || physicalSoon
		}
		return physicalShort || !s.MemoryStale && (legacyRoom == 0 || legacySoon)
	}
	var held, reckoned uint64
	var running int
	for _, p := range w.preparations {
		if eligible(p) && p.ctx.Err() == nil {
			running++
			held = contract.AddBytes(held, p.usedRAM)
			reckoned = contract.AddBytes(reckoned, 2*max(p.usedRAM, p.shortRAM))
		}
	}
	if running == 0 {
		if !physicalShort && !ram.Pressure && !physicalSoon {
			w.ramYield = time.Time{}
		}
		return
	}
	if !first && now.Sub(w.ramYield) < yieldTime && (running < len(w.preparations) || w.stoppingLocked() > 0) {
		return // the RAM of those that stopped is on its way
	}
	w.ramYield = now
	for {
		p := w.firstToYield(eligible)
		w.interruptPreparation(p, s, "ram", errBuildRAM)
		reckoned, running = reckoned-2*max(p.usedRAM, p.shortRAM), running-1
		if running == 0 && !s.MemoryStale && !p.reservedRAM {
			w.buildLeft, p.stoppedAt = p, w.probeGeneration
		}
		free, soon := legacyRoom, legacySoon
		if p.reservedRAM {
			free, soon = physical, physicalSoon
		}
		if running <= 1 || first && (!soon || reckoned <= contract.AddBytes(held, free)) {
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
