package myce

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/fstest"
	"testing/synctest"
	"time"
)

func TestHostHygieneCheckpointLargeDirectoryDoesNotEnumerate(t *testing.T) {
	files := fstest.MapFS{"checkpoints": &fstest.MapFile{Mode: fs.ModeDir}}
	for i := 0; i < 6900; i++ {
		files[fmt.Sprintf("checkpoints/attempt-%d", i)] = &fstest.MapFile{Mode: fs.ModeDir}
	}
	var enumerations, accesses atomic.Int32
	readProbe, checkpointProbe := workerHealthMountProbe, workerHealthCheckpointProbe
	t.Cleanup(func() { workerHealthMountProbe, workerHealthCheckpointProbe = readProbe, checkpointProbe })
	workerHealthMountProbe = func(path string, _ func()) error {
		enumerations.Add(1)
		return errors.New("large-directory stream initialization stalled")
	}
	workerHealthCheckpointProbe = func(path string, progress func()) error {
		if _, err := fs.Stat(files, path); err != nil {
			return err
		}
		// The same fake root supports tiny exclusive access without enumerating
		// its busy attempt directories. No payload file is opened.
		name := path + "/.myce-probe-fake.tmp"
		if _, exists := files[name]; exists {
			return fs.ErrExist
		}
		files[name] = &fstest.MapFile{}
		delete(files, name)
		accesses.Add(1)
		return nil
	}
	m, clock := healthFixture(t, 1)
	access := healthMountAccess("checkpoint")
	p := &hostMountProbe{root: "checkpoint", path: "checkpoints", measure: func(path string, _ func()) hostMountResult {
		return hostMountResult{latency: time.Millisecond, err: access(path, func() {})}
	}}
	m.mounts["checkpoint"] = p
	for i := 0; i < hostHealthWarmup+hostHealthConfirmation+1; i++ {
		clock.Advance(signalRefresh)
		if err := m.sample(context.Background()); err != nil {
			t.Fatal(err)
		}
		await(t, func() bool { return len(p.pending) == 1 })
	}
	got := m.health.History[len(m.health.History)-1].Mounts[0]
	if enumerations.Load() != 0 || accesses.Load() == 0 || got.Reason != "" || got.Adverse {
		t.Fatal("directory enumeration withheld responsive checkpoint access", enumerations.Load(), accesses.Load(), got)
	}
	await(t, func() bool { return len(p.pending) == 1 })
	if err := healthMountAccess("nas")("checkpoints", func() {}); err == nil || enumerations.Load() != 1 {
		t.Fatal("NAS root lost its read-only directory check")
	}
}

func TestHostHygieneCheckpointAccessHangKeepsSingleRequest(t *testing.T) {
	clock := &fakeClock{now: time.Date(2026, 11, 6, 0, 0, 0, 0, time.UTC)}
	release := make(chan struct{})
	var calls atomic.Int32
	checkpointProbe := workerHealthCheckpointProbe
	t.Cleanup(func() { workerHealthCheckpointProbe = checkpointProbe })
	workerHealthCheckpointProbe = func(string, func()) error { calls.Add(1); <-release; return nil }
	p := &hostMountProbe{root: "checkpoint", path: "fake", probe: healthMountAccess("checkpoint")}
	p.sample(clock.Now(), nil)
	await(t, func() bool { return calls.Load() == 1 })
	clock.Advance(checkpointAvailabilityStallBudget) // Unchanged per-operation stall allowance.
	for i := 0; i < hostHealthConfirmation; i++ {
		clock.Advance(signalRefresh)
		p.sample(clock.Now(), nil)
	}
	if p.reason != "mount_probe_stalled" || calls.Load() != 1 {
		t.Fatal("hung checkpoint access was not caught or multiplied", p.reason, calls.Load())
	}
	close(release)
	await(t, func() bool { return len(p.pending) == 1 })
}

func TestHostHygieneCheckpointMetadataUpgradeDropsOldTimings(t *testing.T) {
	clock := &fakeClock{now: time.Date(2026, 11, 6, 0, 0, 0, 0, time.UTC)}
	dir := t.TempDir()
	sample := HostHealthSample{Mounts: []HostMountHealth{{Root: "checkpoint", LatencySeconds: 10}, {Root: "nas", LatencySeconds: .001}}}
	old := hostHealthDisk{MountProbeVersion: "stat-readdir-v1", HostHealth: HostHealth{Baseline: []HostHealthSample{sample}, History: []HostHealthSample{sample}}}
	if err := saveWorkerJSON(dir, "host-health.json", old); err != nil {
		t.Fatal(err)
	}
	m, err := openHostHealth(dir, clock)
	if err != nil {
		t.Fatal(err)
	}
	mounts := m.health.Baseline[0].Mounts
	if len(mounts) != 0 || len(m.health.History[0].Mounts) != 2 {
		t.Fatal("upgrade reused enumeration timings or lost history", m.health)
	}
}

func TestHostHygieneMountSlowHistoryDoesNotWidenBaseline(t *testing.T) {
	m, c := healthFixture(t, 1)
	for i := range m.health.Baseline {
		m.health.Baseline[i].Mounts = []HostMountHealth{{Root: "checkpoint", LatencySeconds: .001}}
	}
	p := &hostMountProbe{root: "checkpoint", path: "sentinel", measure: func(string, func()) hostMountResult { return hostMountResult{latency: 100 * time.Millisecond} }}
	m.mounts["checkpoint"] = p
	for i := 0; i < hostHealthConfirmation+1; i++ {
		c.Advance(signalRefresh)
		if err := m.sample(context.Background()); err != nil {
			t.Fatal(err)
		}
		await(t, func() bool { return len(p.pending) == 1 })
	}
	if got := m.health.History[len(m.health.History)-1].Mounts[0].Reason; got != "mount_probe_slow" {
		t.Fatal("slow probes contaminated healthy baseline", got)
	}
	for _, s := range m.health.Baseline {
		for _, mount := range s.Mounts {
			if mount.LatencySeconds > .001 {
				t.Fatal("adverse probe entered baseline")
			}
		}
	}
}

func TestHostHygieneMountSingleOutstandingAndScopedRecovery(t *testing.T) {
	now := time.Date(2026, 11, 5, 12, 0, 0, 0, time.UTC)
	release := make(chan struct{})
	var calls atomic.Int32
	p := &hostMountProbe{root: "checkpoint", path: "sentinel", probe: func(string, func()) error { calls.Add(1); <-release; return nil }}
	baseline := make([]HostHealthSample, hostHealthWarmup)
	for i := range baseline {
		baseline[i].Mounts = []HostMountHealth{{Root: "checkpoint", LatencySeconds: .001}}
	}
	p.sample(now, baseline)
	await(t, func() bool { return calls.Load() == 1 })
	for i := 0; i < hostHealthConfirmation; i++ {
		p.sample(now.Add(time.Hour), baseline)
	}
	for i := 0; i < 100; i++ {
		if got := p.sample(now.Add(time.Hour), baseline); got.Reason != "mount_probe_stalled" {
			t.Fatal(got)
		}
	}
	if calls.Load() != 1 {
		t.Fatal("timeout created probe swarm")
	}
	m := Machine{HostHealth: &HostHealth{History: []HostHealthSample{{Mounts: []HostMountHealth{{Root: "checkpoint", Reason: "mount_probe_stalled"}}}}}}
	applyHostMountHealth(Worker{}, &m)
	local := &Job{Spec: cpuSpec(1, 1)}
	local.Spec.Resumable = false
	local.Spec.Priority = "production"
	if storageRootReason(local, &m) != "" {
		t.Fatal("local work blocked by remote failure")
	}
	dependent := &Job{Spec: cpuSpec(1, 1)}
	dependent.Spec.SharedInputs = map[string]SharedInput{"data": {NAS: "data", SHA256: strings.Repeat("a", 64), SizeBytes: 1}}
	if storageRootReason(dependent, &m) == "" {
		t.Fatal("dependent work not withheld")
	}
	close(release)
	await(t, func() bool {
		select {
		case <-p.pending:
			p.pending = nil
			return true
		default:
			return false
		}
	})
}

// Replay a working mount, dropped connection, permission-required remount and
// recovery using only an in-memory filesystem and injected scheduling clock.
func TestHostHygieneMountRecoveryReadBackoffAndHumanAlert(t *testing.T) {
	for _, osname := range []string{"linux", "darwin"} {
		t.Run(osname, func(t *testing.T) {
			q, clock := fixture(t)
			files := fstest.MapFS{"root/sentinel": &fstest.MapFile{Data: []byte("ok")}}
			var failure error
			var fakeMu sync.Mutex
			mounted := true
			var fallbackWrites atomic.Int32
			setFailure := func(err error, present bool) { fakeMu.Lock(); failure, mounted = err, present; fakeMu.Unlock() }
			p := &hostMountProbe{root: "checkpoint", path: "root"}
			p.measure = func(string, func()) hostMountResult {
				fakeMu.Lock()
				defer fakeMu.Unlock()
				trigger := func(string) error {
					return statHealthMount("root", func(path string) (os.FileInfo, error) {
						if failure != nil {
							return nil, failure
						}
						return fs.Stat(files, path)
					}, func() {})
				}
				writeProbe := func(string) error {
					if !mounted {
						fallbackWrites.Add(1)
						return errors.New("checkpoint write probe reached fallback")
					}
					return failure
				}
				err := probeRecoveryMount("/storage/checkpoints", "/storage", osname, writeProbe, trigger, func() ([]nasMount, error) {
					if mounted {
						return []nasMount{{root: "/storage", kind: "smbfs"}}, nil
					}
					return nil, nil
				})
				return hostMountResult{latency: time.Millisecond, err: err}
			}
			baseline := make([]HostHealthSample, hostHealthWarmup)
			for i := range baseline {
				baseline[i].Mounts = []HostMountHealth{{Root: "checkpoint", LatencySeconds: .001}}
			}
			sample := func() HostMountHealth { return p.sample(clock.Now(), baseline) }
			complete := func() HostMountHealth {
				t.Helper()
				await(t, func() bool { return p.pending != nil && len(p.pending) == 1 })
				clock.Advance(signalRefresh)
				return sample()
			}
			sample()
			for i := 0; i < hostHealthConfirmation; i++ {
				complete()
			}
			// Join the outstanding healthy request before changing fake filesystem.
			await(t, func() bool { return len(p.pending) == 1 })
			setFailure(errors.New("private SMB connection failure"), true)
			complete() // consumes already-completed healthy request, starts failed read
			dropped := complete()
			if dropped.Reason != "mount_probe_failed" || p.pending != nil {
				t.Fatal(dropped, "missing backoff")
			}
			firstDelay := p.nextProbe.Sub(clock.Now())
			clock.Advance(firstDelay - time.Nanosecond)
			sample()
			if p.pending != nil {
				t.Fatal("recovery ran before backoff")
			}
			clock.Advance(time.Nanosecond)
			sample()
			await(t, func() bool { return len(p.pending) == 1 })
			setFailure(nil, false) // The path still exists on the local fallback.
			complete()             // consumes failed read; next retry sees the absent mount
			if p.nextProbe.Sub(clock.Now()) <= firstDelay {
				t.Fatal("retry did not back off")
			}
			clock.Advance(p.nextProbe.Sub(clock.Now()))
			sample()
			missing := complete()
			m := cpuMachine("worker", "host", "cpu", 2, 8)
			publish := func(mount HostMountHealth) {
				m.UnavailableRoots = nil
				if mount.Reason != "" {
					m.UnavailableRoots = []UnavailableRoot{{Root: "checkpoint", Reason: "configured NAS mount missing"}}
				}
				m.HostHealth = &HostHealth{History: []HostHealthSample{{At: clock.Now(), Mounts: []HostMountHealth{mount}}}}
				applyHostMountHealth(Worker{}, &m)
				check(t, q, m, nil)
			}
			publish(dropped)
			publish(missing)
			if missing.Reason != "mount_not_mounted" || firings(q, "host_mount_action_required") != 0 {
				t.Fatal("an absent mount requested operator action", missing)
			}
			if !q.s.Health.Conditions["hygiene-mount-hold/"+m.ID+"/checkpoint"].Active {
				t.Fatal("absent mount cleared the hold alert")
			}
			setFailure(&os.PathError{Op: "stat", Path: "/storage/checkpoints", Err: os.ErrPermission}, false)
			clock.Advance(p.nextProbe.Sub(clock.Now()))
			sample()
			human := complete()
			if human.Reason != string(mountHumanReason(osname)) {
				t.Fatal(human)
			}
			if fallbackWrites.Load() != 0 {
				t.Fatal("checkpoint write probe ran while the share was absent")
			}
			publish(human)
			publish(human)
			alerts := alertsOf(q, "host_mount_action_required")
			if len(alerts) != 1 || alerts[0].Reason != human.Reason {
				t.Fatal("missing/double human-action wake", alerts)
			}
			stored := q.s.Machines[m.ID]
			if len(stored.UnavailableRoots) != 1 || stored.UnavailableRoots[0].Reason != human.Reason {
				t.Fatal("status lost typed reason")
			}
			local := &Job{Spec: cpuSpec(1, 1)}
			local.Spec.Priority = "production"
			if reason := storageRootReason(local, stored); reason != "" {
				t.Fatal("local work blocked", reason)
			}
			dependent := &Job{Spec: cpuSpec(1, 1)}
			dependent.Spec.SharedInputs = map[string]SharedInput{"data": {NAS: "data", SHA256: strings.Repeat("a", 64), SizeBytes: 1}}
			if storageRootReason(dependent, stored) == "" {
				t.Fatal("NAS work eligible after drop")
			}
			setFailure(nil, true)
			clock.Advance(p.nextProbe.Sub(clock.Now()))
			sample()
			var recovered HostMountHealth
			for i := 0; i < hostHealthConfirmation; i++ {
				recovered = complete()
			}
			if recovered.Reason != "" {
				t.Fatal("did not recover", recovered)
			}
			publish(recovered)
			if reason := storageRootReason(dependent, q.s.Machines[m.ID]); reason != "" {
				t.Fatal("NAS work did not resume", reason)
			}
			await(t, func() bool { return len(p.pending) == 1 })
		})
	}
}

func TestHostHygieneMountRemountAfterLongProbe(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		q, clock, baseline, publish := mountAdmissionFixture(t, "checkpoint")
		release := make(chan struct{})
		remount := sync.OnceFunc(func() { close(release) })
		defer remount()
		var reads int
		p := &hostMountProbe{root: "checkpoint", clock: clock, period: checkpointMetadataInterval,
			last: HostMountHealth{Root: "checkpoint", LatencySeconds: .001}}
		p.measure = func(string, func()) hostMountResult {
			start := clock.Now()
			reads++
			if reads == 1 {
				<-release // A remount frees the blocked metadata call with an I/O error.
				return hostMountResult{latency: clock.Now().Sub(start), err: errors.New("I/O error")}
			}
			return hostMountResult{latency: time.Millisecond}
		}
		tick := func(d time.Duration) HostMountHealth {
			clock.Advance(d)
			mount := p.sample(clock.Now(), baseline)
			synctest.Wait()
			return mount
		}
		tick(0)
		var stalled HostMountHealth
		for range hostHealthConfirmation {
			stalled = tick(checkpointAvailabilityStallBudget)
		}
		if stalled.Reason != "mount_probe_stalled" || publish(stalled) == "" || reads != 1 {
			t.Fatal("blocked metadata read did not hold dependent work with one request", stalled, reads)
		}
		remount()
		synctest.Wait()
		failed := tick(time.Second)
		if failed.Reason != "mount_probe_failed" || publish(failed) == "" {
			t.Fatal("the old probe's failure released the hold", failed)
		}
		// A fresh read should be underway by the next control tick. The
		// remount must not leave the prior blocked call's latency as backoff.
		tick(time.Second)
		if reads != 2 {
			t.Fatal("remounted share did not get a prompt fresh probe", reads)
		}
		for i := 1; i <= hostHealthConfirmation; i++ {
			result := tick(time.Second)
			if held := publish(result) != ""; held != (i < hostHealthConfirmation) {
				t.Fatal("admission did not follow consecutive fresh successes", i, result)
			}
		}
		if alerts := alertsOf(q, "host_mount_action_required"); len(alerts) != 0 {
			t.Fatal("stalled or failed metadata requested operator action", alerts)
		}
	})
}

func TestHostHygieneMountPendingReadCannotConfirmRecovery(t *testing.T) {
	clock := &fakeClock{now: time.Date(2026, 11, 6, 0, 0, 0, 0, time.UTC)}
	release := make(chan struct{})
	p := &hostMountProbe{root: "checkpoint", path: "fake", reason: "mount_linux_operator_required", probe: func(string, func()) error { <-release; return nil }}
	// The first fresh success starts recovery, then the next read stalls within
	// this host's measured deadline. Repeated observations are not new successes.
	p.pending = make(chan hostMountResult, 1)
	p.pending <- hostMountResult{latency: time.Second}
	baseline := []HostHealthSample{{Mounts: []HostMountHealth{{Root: "checkpoint", LatencySeconds: 1}}}}
	p.sample(clock.Now(), baseline)
	for i := 0; i < 100; i++ {
		if got := p.sample(clock.Now(), baseline); got.Reason != "mount_linux_operator_required" {
			t.Fatal("pending read cleared hold", got)
		}
	}
	close(release)
	await(t, func() bool { return len(p.pending) == 1 })
}

func TestHostHygieneMountWarmupAcceptsSuccessfulLatencyVariation(t *testing.T) {
	m, clock := healthFixture(t, 1)
	// Replay the review incident: one accepted 1ms success, then normal 2ms reads.
	m.health.Baseline[0].Mounts = []HostMountHealth{{Root: "checkpoint", LatencySeconds: .001}}
	p := &hostMountProbe{root: "checkpoint", path: "fake", measure: func(string, func()) hostMountResult { return hostMountResult{latency: 2 * time.Millisecond} }}
	m.mounts["checkpoint"] = p
	for i := 0; i < hostHealthWarmup+hostHealthConfirmation+1; i++ {
		clock.Advance(signalRefresh)
		if err := m.sample(context.Background()); err != nil {
			t.Fatal(err)
		}
		await(t, func() bool { return len(p.pending) == 1 })
	}
	if got := m.health.History[len(m.health.History)-1].Mounts[0].Reason; got != "" {
		t.Fatal("healthy variation permanently withheld storage", got)
	}
	successes := 0
	for _, s := range m.health.Baseline {
		for _, mount := range s.Mounts {
			if mount.Root == "checkpoint" && mount.Reason == "" {
				successes++
			}
		}
	}
	if successes < hostHealthWarmup {
		t.Fatal("successful warmup was frozen", successes)
	}
}

func TestHostHygieneMountUpgradeDiscardsOnlyStatBaseline(t *testing.T) {
	clock := &fakeClock{now: time.Date(2026, 11, 6, 0, 0, 0, 0, time.UTC)}
	dir := t.TempDir()
	old := HostHealth{DrainReason: "host_memory_pressure", DiskRecovery: map[string]float64{"disk": 100}, History: []HostHealthSample{{At: clock.Now(), Mounts: []HostMountHealth{{Root: "checkpoint", LatencySeconds: .001}}}}}
	for i := 0; i < hostHealthWarmup; i++ {
		old.Baseline = append(old.Baseline, HostHealthSample{HostHealthReading: HostHealthReading{Load: 1, WakeSeconds: .001}, Mounts: []HostMountHealth{{Root: "checkpoint", LatencySeconds: .001}}})
	}
	// This is the actual unversioned stat-only disk format from #835.
	if err := saveWorkerJSON(dir, "host-health.json", old); err != nil {
		t.Fatal(err)
	}
	m, err := openHostHealth(dir, clock)
	if err != nil {
		t.Fatal(err)
	}
	if m.health.DrainReason != old.DrainReason || m.health.DiskRecovery["disk"] != 100 || len(m.health.History) != 1 || len(m.health.History[0].Mounts) != 1 {
		t.Fatal("upgrade lost other evidence/history")
	}
	for _, s := range m.health.Baseline {
		if len(s.Mounts) != 0 || s.Load != 1 {
			t.Fatal("old probe baseline reused or other baseline lost", s)
		}
	}
	m.disks = map[string]float64{"disk": 200} // Affirmative recovery of the retained disk reserve.
	m.source = func(context.Context) (HostHealthReading, error) {
		return HostHealthReading{Load: 1, WakeSeconds: .001}, nil
	}
	p := &hostMountProbe{root: "checkpoint", path: "fake", measure: func(string, func()) hostMountResult { return hostMountResult{latency: 2 * time.Millisecond} }}
	m.mounts["checkpoint"] = p
	for i := 0; i < hostHealthWarmup+hostHealthConfirmation+1; i++ {
		clock.Advance(signalRefresh)
		if err := m.sample(context.Background()); err != nil {
			t.Fatal(err)
		}
		await(t, func() bool { return len(p.pending) == 1 })
	}
	if got := m.health.History[len(m.health.History)-1].Mounts[0].Reason; got != "" {
		t.Fatal("upgraded probe could not recover", got)
	}
	reopened, err := openHostHealth(dir, clock)
	if err != nil {
		t.Fatal(err)
	}
	fresh := 0
	for _, s := range reopened.health.Baseline {
		fresh += len(s.Mounts)
	}
	if fresh < hostHealthWarmup {
		t.Fatal("current probe baseline not retained on restart", fresh)
	}
}

// Production mount sampling uses one metadata call per five idle minutes,
// independent of the control cadence; a pending call retains its owner.
func TestHostHygieneMountIdleCadence(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clock := &fakeClock{now: time.Unix(100, 0)}
		var calls atomic.Int64
		p := &hostMountProbe{root: "nas", path: "unused", clock: clock, period: checkpointMetadataInterval, measure: func(string, func()) hostMountResult { calls.Add(1); return hostMountResult{latency: time.Millisecond} }}
		p.sample(clock.Now(), nil)
		synctest.Wait()
		if got := p.sample(clock.Now(), nil); got.Reason != "" || got.Adverse {
			t.Fatal("first successful access did not establish idle health", got)
		}
		for i := 0; i < 600; i++ {
			clock.Advance(100 * time.Millisecond)
			if got := p.sample(clock.Now(), nil); got.Reason != "" || got.Adverse {
				t.Fatal("cached healthy mount became unavailable between probes", got)
			}
			synctest.Wait()
		}
		if calls.Load() != 1 {
			t.Fatal("idle metadata poll multiplied", calls.Load())
		}
		clock.Advance(checkpointMetadataInterval)
		p.sample(clock.Now(), nil)
		synctest.Wait()
		if calls.Load() != 2 {
			t.Fatal("mount recovery check lost", calls.Load())
		}
	})
}

// A NAS reboot fails the idle probe for a few minutes. Once storage answers,
// the host must return to storage-backed work within one stall allowance plus
// the fresh confirmations, not after several idle periods. A stalled retry
// stays the only request, and a mount that never completes the consecutive
// confirmations stays withheld.
func TestHostHygieneMountRecoversSoonAfterOutage(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const tick = time.Second // Production control cadence (worker default interval).
		clock := &fakeClock{now: time.Unix(100, 0)}
		var calls atomic.Int64
		var mode atomic.Int32 // 0 healthy, 1 failing, 2 hanging, 3 flapping
		release := make(chan struct{})
		p := &hostMountProbe{root: "nas", path: "unused", clock: clock, period: checkpointMetadataInterval, measure: func(string, func()) hostMountResult {
			n := calls.Add(1)
			switch mode.Load() {
			case 1:
				return hostMountResult{latency: time.Millisecond, err: errors.New("operation timed out")}
			case 2:
				<-release
			case 3:
				if n%hostHealthConfirmation == 0 {
					return hostMountResult{latency: time.Millisecond, err: errors.New("operation timed out")}
				}
			}
			return hostMountResult{latency: time.Millisecond}
		}}
		// Admission withholds storage roots by the reported reason (applyHostMountHealth).
		withheld := func() bool {
			clock.Advance(tick)
			got := p.sample(clock.Now(), nil)
			synctest.Wait()
			return mountHealthWithholds(got.Reason)
		}
		withheld()
		if withheld() {
			t.Fatal("healthy mount not established", p.reason)
		}
		// Storage fails at the next idle probe and stays down for three minutes.
		clock.Advance(checkpointMetadataInterval)
		mode.Store(1)
		for p.reason != "mount_probe_failed" {
			withheld()
		}
		outage := clock.Now().Add(3 * time.Minute)
		for clock.Now().Before(outage) {
			if !withheld() {
				t.Fatal("failed mount cleared during the outage")
			}
		}
		mode.Store(0)
		returned := clock.Now()
		bound := checkpointAvailabilityStallBudget + (2*hostHealthConfirmation+1)*tick
		for withheld() {
			if clock.Now().Sub(returned) > bound {
				t.Fatalf("still withheld %s after storage returned; bound %s", clock.Now().Sub(returned), bound)
			}
		}
		t.Logf("recovered %s after storage returned", clock.Now().Sub(returned))
		// Recovered storage returns to one access per idle period.
		before := calls.Load()
		for range int(checkpointMetadataInterval/tick) - 1 {
			withheld()
		}
		if calls.Load() != before {
			t.Fatal("recovered mount kept probing faster than the idle period", calls.Load()-before)
		}

		// A retry that stalls in the kernel is never duplicated and cannot clear.
		mode.Store(1)
		for p.reason != "mount_probe_failed" {
			withheld()
		}
		mode.Store(2)
		before = calls.Load()
		for range int(10 * checkpointAvailabilityStallBudget / tick) {
			if !withheld() {
				t.Fatal("stalled retry cleared the failed mount")
			}
		}
		if calls.Load() != before+1 {
			t.Fatal("stalled retry was duplicated", calls.Load()-before)
		}
		mode.Store(3) // Never more than confirmation-1 consecutive successes.
		close(release)
		for range int(checkpointMetadataInterval / tick) {
			if !withheld() {
				t.Fatal("flapping mount cleared without consecutive confirmations")
			}
		}
		mode.Store(0)
		for withheld() {
			if clock.Now().Sub(returned) > 2*time.Hour {
				t.Fatal("mount never recovered after flapping stopped")
			}
		}
	})
}
