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

// Fixed codes only: filesystem errors and mount sources may contain secrets.
type mountRecoveryError string

func (e mountRecoveryError) Error() string { return string(e) }

const mountNotMounted = "mount_not_mounted"

func mountHumanReason(osname string) mountRecoveryError {
	if osname == "darwin" {
		return "mount_macos_approval_required"
	}
	return "mount_linux_operator_required"
}

// Access is the supported, unprivileged automount trigger on both systems. We
// never invoke mount, sudo, Finder, AppleScript, or a credential helper. A failed
// trigger is retried by the same single-outstanding probe lane.
func probeRecoveryMount(path, required, osname string, probe, trigger func(string) error, inventory func() ([]nasMount, error)) error {
	mounts, err := inventory()
	if err != nil {
		return mountRecoveryError("mount_inventory_unavailable")
	}
	for _, m := range mounts {
		if withinNAS(m.root, path) && (required == "" || len(m.root) > len(required)) {
			required = m.root
		}
	}
	// Trigger automount with metadata only while the known share is absent.
	// A subsequent sample proves checkpoint writes on the recovered mount.
	triggerOnly := trigger != nil && required != "" && !slices.ContainsFunc(mounts, func(m nasMount) bool {
		return m.kind != "autofs" && withinNAS(m.root, required)
	})
	if triggerOnly {
		err = trigger(path)
	} else {
		err = probe(path)
	}
	if required == "" {
		return err
	} // Explicit local checkpoint roots stay local.
	if errors.Is(err, os.ErrPermission) {
		return mountHumanReason(osname)
	}
	// Re-read after access: an automount can have become a real network mount.
	mounts, invErr := inventory()
	if invErr != nil {
		return mountRecoveryError("mount_inventory_unavailable")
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
		return mountRecoveryError(mountNotMounted)
	}
	if (!mounted || triggerOnly) && err == nil {
		return mountRecoveryError("mount_automount_pending")
	}
	return err
}

func healthMountAccess(role string) func(string, func()) error {
	if role == "checkpoint" {
		return workerHealthCheckpointProbe
	}
	return workerHealthMountProbe
}

func recoveryMountProbe(w Worker, role, path string) func(string, func()) error {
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
	return func(_ string, progress func()) error {
		if w.rootMonitor != nil {
			w.rootMonitor.mu.Lock()
			if expected := w.rootMonitor.expected[role]; expected != "" {
				required = expected
			}
			w.rootMonitor.mu.Unlock()
		}
		var trigger func(string) error
		if role == "checkpoint" {
			trigger = func(path string) error { return workerHealthMountProbe(path, progress) }
		}
		return probeRecoveryMount(path, required, runtime.GOOS, func(path string) error { return probe(path, progress) }, trigger, func() ([]nasMount, error) {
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
	latency    time.Duration
	err        error
	generation uint64
	dataProof  bool
}
type hostMountProbe struct {
	period      time.Duration
	root, path  string
	clock       Clock
	progressed  atomic.Pointer[time.Time]
	probe       func(string, func()) error
	measure     func(string, func()) hostMountResult
	pending     chan hostMountResult
	started     time.Time
	stalled     bool // The outstanding operation exceeded its no-progress allowance.
	last        HostMountHealth
	failure     *CheckpointStorageEvidence
	candidate   string
	consecutive int
	reason      string
	nextProbe   time.Time
	timing      probeTiming
	retryDelay  time.Duration
	storage     *hostHealthMonitor
	dataProbe   func(string, uint64, func()) error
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
	// This learned whole-sequence band is advisory. Admission instead uses the
	// existing #234 per-operation no-progress allowance, including during warmup.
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
	// Completing within one control interval costs less than one opportunity
	// for the worker to act on the result. The learned band still describes
	// probe cost for retry spacing and larger changes in latency.
	slowLimit := max(limit, p.timing.controlPeriod()).Seconds()
	completed := false
	var r hostMountResult
	if p.pending != nil {
		select {
		case r = <-p.pending:
			p.pending, completed = nil, true
			if p.storage != nil && !p.storage.storageResult(p, r, now) {
				completed = false
				break
			}
			p.last = HostMountHealth{Root: p.root, LatencySeconds: r.latency.Seconds()}
			if r.err != nil {
				if p.root == "checkpoint" {
					p.failure = checkpointProbeFailure(r.err, now)
				}
				p.last.Reason = "mount_probe_failed"
				var recovery mountRecoveryError
				if errors.As(r.err, &recovery) {
					p.last.Reason = string(recovery)
				}
			} else {
				p.failure = nil
			}
		default:
		}
	}
	result := p.last
	result.Root = p.root
	result.SlowThresholdSeconds = slowLimit
	result.StallAllowanceSeconds = checkpointAvailabilityStallBudget.Seconds()
	if p.pending != nil {
		result.PendingSeconds = max(0, now.Sub(p.started).Seconds())
		progressed := p.started
		if at := p.progressed.Load(); at != nil {
			progressed = *at
		}
		result.OperationAgeSeconds = max(0, now.Sub(progressed).Seconds())
		if result.OperationAgeSeconds >= result.StallAllowanceSeconds {
			p.stalled = true
			result.Reason = "mount_probe_stalled"
			return p.confirm(result, false)
		}
		// An unfinished read, even with progress, cannot clear a failed/stalled
		// episode. Recovery still requires fresh successful completions.
		if mountHealthWithholds(p.reason) {
			result.Reason, result.Adverse = p.reason, true
			return result
		}
		if result.LatencySeconds == 0 {
			result.Reason = mountProbePending
			return p.confirm(result, false)
		}
		if len(base) < hostHealthWarmup || result.PendingSeconds <= slowLimit {
			result.Reason = p.reason
			return result
		}
		result.Reason = "mount_probe_slow"
		return p.confirm(result, false)
	}
	if completed && len(base) >= hostHealthWarmup && result.LatencySeconds > slowLimit && result.Reason == "" {
		result.Reason = "mount_probe_slow"
	}
	if !completed && result.LatencySeconds == 0 && result.Reason == "" {
		result.Reason = mountProbePending
	}
	if !completed && result.Reason == "" {
		// A cached success is not fresh recovery evidence.
		result.Reason = p.reason
	} else {
		result = p.confirm(result, completed)
	}
	if completed {
		p.schedule(now, r, limit)
	}
	if !now.Before(p.nextProbe) {
		p.pending, p.started = make(chan hostMountResult, 1), now
		p.stalled = false
		p.progressed.Store(&now)
		done, path, probe, measure := p.pending, p.path, p.probe, p.measure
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
			probe = func(path string, progress func()) error { return read(path, cycle, progress) }
		}
		clock := p.clock
		if clock == nil {
			clock = RealClock{}
		}
		go func() {
			progress := func() {
				at := clock.Now()
				p.progressed.Store(&at)
			}
			if measure != nil && !data {
				result := measure(path, progress)
				result.generation = generation
				done <- result
				return
			}
			started := time.Now() // OS elapsed I/O measurement, never a scheduling clock.
			err := probe(path, progress)
			done <- hostMountResult{latency: time.Since(started), err: err, generation: generation, dataProof: data}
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
	if r.err != nil {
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
	if mountHealthWithholds(p.reason) {
		return true
	}
	state := p.backingFault()
	return state != nil && state.fault.Active && state.owner == p.root
}

const mountProbePending = "mount_probe_pending"

func mountHealthWithholds(reason string) bool {
	return reason != "" && reason != "mount_probe_slow"
}

func (p *hostMountProbe) confirm(result HostMountHealth, fresh bool) HostMountHealth {
	result.Adverse = result.Reason != ""
	// Initial pending is absence of evidence, not a failed access. One
	// completed success establishes health; real failed/stalled episodes still
	// require the existing consecutive fresh recovery observations.
	if p.reason == mountProbePending && fresh && !mountHealthWithholds(result.Reason) {
		p.reason, p.candidate, p.consecutive = "", "", 0
	}
	if result.Reason != "" && result.Reason != "mount_probe_slow" && result.Reason != "mount_probe_stalled" {
		p.reason, p.candidate, p.consecutive = result.Reason, result.Reason, 0
		return result
	}
	candidate := result.Reason
	if mountHealthWithholds(p.reason) && !mountHealthWithholds(candidate) {
		if !fresh {
			result.Reason = p.reason
			return result
		}
		// Fast and advisory fresh completions both establish access;
		// alternating them must not reset successful recovery evidence.
		candidate = "recovered"
	}
	if candidate != p.candidate {
		p.candidate, p.consecutive = candidate, 0
	}
	p.consecutive++
	if p.consecutive >= hostHealthConfirmation {
		p.reason = result.Reason
	}
	result.Reason = p.reason
	return result
}

// Reuse dependency-specific withholding instead of a global NAS drain.
func applyHostMountHealth(w Worker, m *Machine) {
	if m.HostHealth == nil || len(m.HostHealth.History) == 0 {
		return
	}
	s := m.HostHealth.History[len(m.HostHealth.History)-1]
	mark := func(role, reason string) {
		for i := range m.UnavailableRoots {
			if m.UnavailableRoots[i].Root == role {
				// An unfinished probe cannot replace a known missing mount.
				if reason != mountProbePending {
					m.UnavailableRoots[i].Reason = reason
				}
				return
			}
		}
		m.UnavailableRoots = append(m.UnavailableRoots, UnavailableRoot{Root: role, Reason: reason})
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
