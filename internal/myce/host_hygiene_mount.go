package myce

import (
	"context"
	"errors"
	"os"
	"runtime"
	"slices"
	"sync/atomic"
	"time"

	"mycelium/internal/probeguard"
)

// Idle mount health checks metadata only. Actual payload/cache I/O supplies
// data-path failures and recovery evidence; metadata success cannot clear those.
func workerHealthMountProbe(path string, progress func()) error {
	probeguard.Check()
	return statHealthMount(path, os.Stat, progress)
}

// Reuse checkpoint admission's exclusive create/close/remove access check.
// ReadDir(1) can enumerate a large SMB directory while opening its stream on
// macOS; health sampling must not repeatedly scan active checkpoint entries.
func workerHealthCheckpointProbe(path string, progress func()) error {
	probeguard.Check()
	return workerCheckpointAvailable(path, progress)
}

func statHealthMount(path string, stat func(string) (os.FileInfo, error), progress func()) error {
	info, err := stat(path)
	progress()
	if err == nil && !info.IsDir() {
		return errors.New("mount root is not a directory")
	}
	return err
}

// The wire uses fixed codes. Filesystem errors and mount sources can contain
// private data and stay with the probe.
type mountProbeOutcome string

const (
	mountProbePending                            = "mount_probe_pending"
	mountAutomountPending      mountProbeOutcome = "mount_automount_pending"
	mountProbeFailed           mountProbeOutcome = "mount_probe_failed"
	mountProbeStalled          mountProbeOutcome = "mount_probe_stalled"
	mountInventoryUnavailable  mountProbeOutcome = "mount_inventory_unavailable"
	mountMacOSApprovalRequired mountProbeOutcome = "mount_macos_approval_required"
	mountLinuxOperatorRequired mountProbeOutcome = "mount_linux_operator_required"
	mountStorageFault          mountProbeOutcome = "mount_storage_fault"
	mountNotMounted                              = "mount_not_mounted"
)

func (o mountProbeOutcome) actionRequired() bool {
	return o == mountMacOSApprovalRequired || o == mountLinuxOperatorRequired
}

func (o mountProbeOutcome) accessFailure() bool {
	return o == mountProbeFailed || o == mountProbeStalled || o.actionRequired()
}

type mountAccessResult struct {
	outcome mountProbeOutcome
	err     error
}

func mountAccessOutcome(err error) mountAccessResult {
	if err == nil {
		return mountAccessResult{}
	}
	return mountAccessResult{mountProbeFailed, err}
}

// Access is the supported, unprivileged automount trigger on both systems. A
// successful trigger schedules a separate access probe, even if the inventory
// already shows the new network mount.
func probeRecoveryMount(path, required, osname string, probe, trigger func(string) error, inventory func() ([]nasMount, error)) mountAccessResult {
	mounts, err := inventory()
	if err != nil {
		return mountAccessResult{outcome: mountInventoryUnavailable}
	}
	for _, m := range mounts {
		if withinNAS(m.root, path) && (required == "" || len(m.root) > len(required)) {
			required = m.root
		}
	}
	access := probe
	triggerOnly := trigger != nil && required != "" && !slices.ContainsFunc(mounts, func(m nasMount) bool {
		return m.kind != "autofs" && withinNAS(m.root, required)
	})
	if triggerOnly {
		access = trigger
	}
	result := mountAccessOutcome(access(path))
	if required == "" {
		return result // Explicit local checkpoint roots stay local.
	}
	if result.err != nil {
		if errors.Is(result.err, os.ErrPermission) {
			result.outcome = mountLinuxOperatorRequired
			if osname == "darwin" {
				result.outcome = mountMacOSApprovalRequired
			}
		}
		return result
	}
	mounts, err = inventory()
	if err != nil {
		return mountAccessResult{outcome: mountInventoryUnavailable}
	}
	mounted, automount := false, false
	for _, m := range mounts {
		if withinNAS(m.root, required) {
			if m.kind == "autofs" {
				automount = true
			} else {
				mounted = true
			}
		}
	}
	if !mounted && !automount {
		return mountAccessResult{outcome: mountNotMounted}
	}
	if !mounted || triggerOnly {
		return mountAccessResult{outcome: mountAutomountPending}
	}
	return result
}

func healthMountAccess(role string) func(string, func()) error {
	if role == "checkpoint" {
		return workerHealthCheckpointProbe
	}
	return workerHealthMountProbe
}

func recoveryMountProbe(w Worker, role, path string) func(string, func(), func(bool)) mountAccessResult {
	probe := healthMountAccess(role)
	required := ""
	if w.ServiceConfig != nil && withinNAS(w.ServiceConfig.NAS, path) && w.ServiceConfig.NAS != "" {
		required = w.ServiceConfig.NAS
	}
	if w.rootMonitor != nil {
		w.rootMonitor.mu.Lock()
		if expected := w.rootMonitor.expected[role]; expected != "" {
			required = expected
		}
		w.rootMonitor.mu.Unlock()
	}
	return func(_ string, progress func(), accessing func(bool)) mountAccessResult {
		if w.rootMonitor != nil {
			w.rootMonitor.mu.Lock()
			if expected := w.rootMonitor.expected[role]; expected != "" {
				required = expected
			}
			w.rootMonitor.mu.Unlock()
		}
		wrapAccess := func(access func(string, func()) error) func(string) error {
			return func(path string) error {
				accessing(true)
				defer accessing(false)
				return access(path, progress)
			}
		}
		var trigger func(string) error
		if role == "checkpoint" {
			trigger = wrapAccess(workerHealthMountProbe)
		}
		return probeRecoveryMount(path, required, runtime.GOOS, wrapAccess(probe), trigger, func() ([]nasMount, error) {
			probeguard.Check()
			defer progress()
			return mountedNASInventory(context.Background(), runtime.GOOS, func(ctx context.Context, _ string, _ ...string) ([]byte, error) {
				if runtime.GOOS == "linux" {
					return os.ReadFile("/proc/mounts")
				}
				return cachedMountInventory(ctx)
			})
		})
	}
}

type hostMountResult struct {
	mountAccessResult
	latency     time.Duration
	accessDelay time.Duration // Longest interval without filesystem progress.
	generation  uint64
	dataProof   bool
}
type hostMountProbe struct {
	period            time.Duration
	root, path        string
	clock             Clock
	accessProgress    atomic.Pointer[time.Time]
	probe             func(string, func(), func(bool)) mountAccessResult
	pending           chan hostMountResult
	started           time.Time
	stalled           bool // The outstanding operation exceeded its no-progress allowance.
	last              HostMountHealth
	failure           *CheckpointStorageEvidence
	recoveryRemaining int
	recoveryReason    mountProbeOutcome
	nextProbe         time.Time
	timing            probeTiming
	retryDelay        time.Duration
	storage           *hostHealthMonitor
	dataProbe         func(string, uint64, func()) error
}

func workerHealthMounts(w Worker) map[string]string {
	roots := map[string]string{}
	if w.CheckpointRoot != "" {
		roots["checkpoint"] = w.CheckpointRoot
	}
	if w.ServiceConfig != nil && w.ServiceConfig.NAS != "" {
		roots["nas"] = w.ServiceConfig.NAS
	}
	return roots
}

// An uninterruptible kernel request remains owned until completion. Sampling
// never waits for it and a userspace timeout never creates another request.
func (p *hostMountProbe) sample(now time.Time, baseline []HostHealthSample) HostMountHealth {
	base := slices.DeleteFunc(slices.Clone(baseline), func(s HostHealthSample) bool {
		return !slices.ContainsFunc(s.Mounts, func(m HostMountHealth) bool {
			return m.Root == p.root && m.LatencySeconds > 0 && m.PendingSeconds == 0 && m.Reason == "" && !m.Adverse
		})
	})
	// The learned probe cost spaces retries. Stall detection uses the existing
	// filesystem no-progress allowance, independently of the retry cadence.
	limit := p.timing.controlPeriod()
	if len(base) > 0 {
		_, hi := healthBand(base, func(s HostHealthSample) float64 {
			for _, m := range s.Mounts {
				if m.Root == p.root {
					return m.LatencySeconds
				}
			}
			return 0
		})
		limit = max(time.Nanosecond, time.Duration(hi*float64(time.Second)))
	}
	completed := false
	var r hostMountResult
	if p.pending != nil {
		select {
		case r = <-p.pending:
			p.pending, completed = nil, true
			if r.accessDelay >= checkpointAvailabilityStallBudget {
				p.stalled = true
				if !r.outcome.accessFailure() {
					r.outcome = mountProbeStalled
				}
			}
			if p.storage != nil && !p.storage.storageResult(p, r, now) {
				completed = false
				break
			}
			p.last = HostMountHealth{Root: p.root, LatencySeconds: r.latency.Seconds(), Reason: r.outcome}
			if r.outcome == mountProbeStalled {
				p.last.OperationAgeSeconds = r.accessDelay.Seconds()
			}
			if p.root == "checkpoint" && r.err != nil {
				p.failure = checkpointProbeFailure(r.err, now)
			} else if r.outcome == "" {
				p.failure = nil
			}
		default:
		}
	}
	result := p.last
	result.Root = p.root
	result.StallAllowanceSeconds = checkpointAvailabilityStallBudget.Seconds()
	if p.pending != nil {
		result.PendingSeconds = max(0, now.Sub(p.started).Seconds())
		result.OperationAgeSeconds = 0
		// The stall allowance covers two 15 s intervals, from the observed
		// 14.90 s contended filesystem operation (#289). Check it only while
		// a filesystem access is running. Inventory and follow-up may wait.
		if at := p.accessProgress.Load(); at != nil {
			result.OperationAgeSeconds = max(0, now.Sub(*at).Seconds())
			if result.OperationAgeSeconds >= result.StallAllowanceSeconds {
				p.stalled = true
				result.Reason = mountProbeStalled
				return p.confirm(result, true)
			}
		}
		if result.Reason == "" && result.LatencySeconds == 0 {
			result.Reason = mountProbePending
		}
		return p.confirm(result, false)
	}
	result = p.confirm(result, completed)
	if completed {
		p.schedule(now, r, limit)
	}
	if !now.Before(p.nextProbe) {
		p.pending, p.started = make(chan hostMountResult, 1), now
		p.stalled = false
		done, path, probe := p.pending, p.path, p.probe
		generation, data := p.faultGeneration(), false
		if state := p.backingFault(); state != nil && state.fault.Active && state.fault.Data && state.owner == p.root {
			data = true
			path = state.source
			cycle := state.cycle
			state.cycle++
			read := p.dataProbe
			if read == nil {
				read = workerStorageReopen
			}
			probe = func(path string, progress func(), accessing func(bool)) mountAccessResult {
				accessing(true)
				defer accessing(false)
				return mountAccessOutcome(read(path, cycle, progress))
			}
		}
		clock := p.clock
		if clock == nil {
			clock = RealClock{}
		}
		go func() {
			var accessDelay time.Duration
			accessing := func(active bool) {
				now := clock.Now()
				var next *time.Time
				if active {
					next = &now
				}
				if previous := p.accessProgress.Swap(next); previous != nil {
					accessDelay = max(accessDelay, now.Sub(*previous))
				}
			}
			progress := func() {
				if p.accessProgress.Load() != nil {
					accessing(true)
				}
			}
			started := time.Now() // OS elapsed I/O measurement, never a scheduling clock.
			result := probe(path, progress, accessing)
			done <- hostMountResult{mountAccessResult: result, latency: time.Since(started), accessDelay: accessDelay, generation: generation, dataProof: data}
		}()
	}
	return result
}

// schedule spaces the next access after a completed one. It runs after
// confirm, so it sees whether this result finished a recovery.
//
// While withheld (a failed or stalled episode, or an active storage fault this
// probe owns), spacing comes from the observed probe cost, never the healthy
// idle period: a five-minute idle period times the consecutive confirmations
// kept recovered hosts out of storage-backed work for over ten minutes after
// the NAS returned. Waiting at least one probe cost keeps a probe's duty cycle
// at or below one half while withheld. Confirmations are still separate fresh
// completions, any failure still resets them, and one request stays
// outstanding at a time, so a stalled kernel call is never duplicated.
//
// Failed retries start at that cost and double, so an outage costs
// logarithmically many failed attempts. The doubling stops at the per-operation
// stall allowance, which already bounds how long a NAS operation may go
// without progress (#234). Storage that has returned is therefore retried
// within one allowance, or one progressing attempt's own cost if that is
// longer. A blocked operation's elapsed time describes the old stall, so once
// it returns, restart the fast cadence without inheriting that delay.
func (p *hostMountProbe) schedule(now time.Time, r hostMountResult, limit time.Duration) {
	cost := max(limit, r.latency)
	if p.stalled {
		cost = min(limit, checkpointAvailabilityStallBudget)
		p.retryDelay = 0
	}
	if r.outcome != "" && r.outcome != mountAutomountPending {
		p.retryDelay = max(cost, min(2*p.retryDelay, checkpointAvailabilityStallBudget))
		p.nextProbe = now.Add(p.retryDelay)
		return
	}
	healthy := time.Time{}
	if p.period > 0 {
		healthy = now.Add(max(p.period, 10*r.latency))
	}
	if p.withheld() {
		// Space a confirmation from the success's completion, not from the
		// sampling tick that noticed it, so each one costs one tick, not two.
		// It is never later than a healthy root's next access.
		finished := p.started.Add(r.latency)
		if finished.After(now) {
			finished = now
		}
		p.nextProbe = finished.Add(cost)
		if healthy.Before(p.nextProbe) {
			p.nextProbe = healthy
		}
		return
	}
	p.retryDelay, p.nextProbe = 0, healthy
}

func (p *hostMountProbe) withheld() bool {
	if p.recoveryRemaining > 0 || p.last.Reason == mountAutomountPending {
		return true
	}
	state := p.backingFault()
	return state != nil && state.fault.Active && state.owner == p.root
}

func mountHealthWithholds(outcome mountProbeOutcome) bool {
	return outcome != "" && outcome != "mount_probe_slow" // Predecessor advisory.
}

func (p *hostMountProbe) confirm(result HostMountHealth, fresh bool) HostMountHealth {
	// A trigger awaits its first access check. It supplies no recovery evidence
	// and leaves any outstanding failure and its confirmations in place.
	if fresh && result.Reason != mountAutomountPending {
		if result.Reason == "" {
			p.recoveryRemaining = max(0, p.recoveryRemaining-1)
		} else {
			p.recoveryReason, p.recoveryRemaining = result.Reason, hostHealthConfirmation
		}
	}
	if p.recoveryRemaining > 0 {
		result.Reason = p.recoveryReason
	}
	result.Adverse = result.Reason != ""
	return result
}

// Reuse dependency-specific withholding instead of a global NAS drain.
func applyHostMountHealth(w Worker, m *Machine) {
	if m.HostHealth == nil || len(m.HostHealth.History) == 0 {
		return
	}
	s := m.HostHealth.History[len(m.HostHealth.History)-1]
	mark := func(role string, reason mountProbeOutcome) {
		for i := range m.UnavailableRoots {
			if m.UnavailableRoots[i].Root == role {
				// An unfinished probe cannot replace a known missing mount.
				if reason != mountProbePending {
					m.UnavailableRoots[i].Reason = string(reason)
				}
				return
			}
		}
		m.UnavailableRoots = append(m.UnavailableRoots, UnavailableRoot{Root: role, Reason: string(reason)})
	}
	for _, probe := range s.Mounts {
		if !mountHealthWithholds(probe.Reason) {
			continue
		}
		if probe.Root != "nas" {
			mark(probe.Root, probe.Reason)
			continue
		}
		if probe.Root == "nas" && w.ServiceConfig != nil {
			roots := w.storageRoots()
			nas := roots["nas"]
			for _, role := range []string{"job-files", "model", "model-cache", "environment-source", "environment", "file-cache", "extension"} {
				root := roots[role]
				if root.path != "" && nas.backing != "" && withinNAS(nas.path, root.path) && root.backing == nas.backing {
					mark(role, probe.Reason)
				}
			}
		}
	}
}
