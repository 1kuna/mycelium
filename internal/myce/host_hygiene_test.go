package myce

import (
	"errors"
	"testing"
	"time"
)

// Other worker fixtures keep the new optional hardware boundary synthetic.
// Health tests inject their observations explicitly.
func init() { workerHostHealthSource = nil }

func TestMountProbeDegradationAlerts(t *testing.T) {
	const controlPeriod = time.Second
	for _, tc := range []struct {
		name      string
		period    time.Duration
		latency   time.Duration
		err       error
		pending   bool
		inventory bool
		reason    string
		held      bool
	}{
		{name: "normal jitter", latency: 2300 * time.Microsecond},
		{name: "normal jitter with faster control", period: 100 * time.Millisecond, latency: 2300 * time.Microsecond},
		{name: "slow completion", latency: 2 * controlPeriod},
		{name: "slow pending probe", latency: 2 * controlPeriod, pending: true},
		{name: "inventory wait", latency: checkpointAvailabilityStallBudget, pending: true, inventory: true},
		{name: "stalled", latency: checkpointAvailabilityStallBudget, pending: true, reason: "mount_probe_stalled", held: true},
		{name: "failed", latency: time.Millisecond, err: errors.New("fixture mount failed"), reason: "mount_probe_failed", held: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			q, clock := fixture(t)
			m := machine("worker", "fake")
			period := tc.period
			if period == 0 {
				period = controlPeriod
			}
			p := hostMountProbe{
				root: "nas", period: checkpointMetadataInterval, timing: probeTiming{base: period},
				last: HostMountHealth{Root: "nas", LatencySeconds: .001},
			}
			baseline := make([]HostHealthSample, hostHealthWarmup)
			for i := range baseline {
				sample := p.last
				sample.LatencySeconds = (time.Duration(900+i%3*100) * time.Microsecond).Seconds()
				baseline[i].Mounts = []HostMountHealth{sample}
			}
			for i := range hostHealthConfirmation {
				now := clock.Now()
				if !tc.pending || i == 0 {
					p.pending = make(chan hostMountResult, 1)
					p.started = now.Add(-tc.latency)
					if tc.pending && !tc.inventory {
						p.accessProgress.Store(&p.started)
					}
				}
				if !tc.pending {
					p.pending <- hostMountResult{latency: tc.latency, mountAccessResult: mountAccessOutcome(tc.err)}
				}
				outstanding := p.pending
				result := p.sample(now, baseline)
				if tc.pending && p.pending != outstanding {
					t.Fatal("sampling started another probe while access was outstanding")
				}
				m.HostHealth = &HostHealth{History: []HostHealthSample{{At: now, Mounts: []HostMountHealth{result}}}}
				check(t, q, m, nil)
				clock.Advance(period)
			}
			q.mu.Lock()
			defer q.mu.Unlock()
			events := alertsOf(q, "host_mount_degraded")
			if tc.reason == "" {
				if n := firings(q, "host_mount_degraded"); n != 0 {
					t.Fatalf("normal latency fired %d alerts: %+v", n, events)
				}
			} else if n := firings(q, "host_mount_degraded"); n != 1 || events[0].Reason != tc.reason {
				t.Fatalf("want one %s alert, got %d: %+v", tc.reason, n, events)
			}
			if n := firings(q, "host_mount_unavailable"); (n > 0) != tc.held {
				t.Fatalf("mount unavailable alerts=%d, want hold=%t", n, tc.held)
			}
		})
	}
}

func TestAutomountTriggerDoesNotFireDegradationAlert(t *testing.T) {
	q, clock := fixture(t)
	path := t.TempDir()
	mounted := false
	access := probeRecoveryMount(path, path, "linux", func(string) error {
		t.Fatal("access probe ran before the automount trigger")
		return nil
	}, func(string) error {
		mounted = true
		return nil
	}, func() ([]nasMount, error) {
		if mounted {
			return []nasMount{{root: path, kind: "nfs"}}, nil
		}
		return []nasMount{{root: path, kind: "autofs"}}, nil
	})
	now := clock.Now()
	p := hostMountProbe{root: "checkpoint", period: checkpointMetadataInterval, started: now, pending: make(chan hostMountResult, 1)}
	p.pending <- hostMountResult{latency: time.Millisecond, mountAccessResult: access}
	result := p.sample(now, nil)
	if !mounted || result.Reason != mountAutomountPending {
		t.Fatalf("expected the triggered mount to await its access probe, got %+v", result)
	}
	m := machine("worker", "fake")
	m.HostHealth = &HostHealth{History: []HostHealthSample{{At: now, Mounts: []HostMountHealth{result}}}}
	check(t, q, m, nil)
	q.mu.Lock()
	defer q.mu.Unlock()
	if n := firings(q, "host_mount_degraded"); n != 0 {
		t.Fatalf("a successful trigger awaiting access confirmation fired %d degradation alerts", n)
	}
	if n := firings(q, "host_mount_unavailable"); n != 0 {
		t.Fatalf("a successful trigger awaiting access confirmation fired %d unavailable alerts", n)
	}
}

func TestMountStallRecoverySurvivesAutomountTrigger(t *testing.T) {
	q, clock := fixture(t)
	now := clock.Now()
	p := hostMountProbe{root: "checkpoint", period: checkpointMetadataInterval, started: now, pending: make(chan hostMountResult, 1)}
	p.accessProgress.Store(&now)
	m := machine("worker", "fake")
	observe := func() HostMountHealth {
		t.Helper()
		now := clock.Now()
		result := p.sample(now, nil)
		m.HostHealth = &HostHealth{History: []HostHealthSample{{At: now, Mounts: []HostMountHealth{result}}}}
		m.UnavailableRoots = nil
		applyHostMountHealth(Worker{}, &m)
		check(t, q, m, nil)
		return result
	}
	clock.Advance(checkpointAvailabilityStallBudget)
	if got := observe(); got.Reason != mountProbeStalled {
		t.Fatalf("expected a stalled probe, got %+v", got)
	}
	p.accessProgress.Store(nil)
	p.pending <- hostMountResult{latency: checkpointAvailabilityStallBudget, mountAccessResult: mountAccessResult{outcome: mountAutomountPending}}
	if got := observe(); len(m.UnavailableRoots) != 1 {
		t.Fatalf("a trigger released the stall's hold: %+v", got)
	}
	for success := 1; success <= 3; success++ {
		now := clock.Now()
		p.started, p.pending = now, make(chan hostMountResult, 1)
		p.pending <- hostMountResult{latency: time.Millisecond}
		if got := observe(); (len(m.UnavailableRoots) != 0) != (success < 3) {
			t.Fatalf("withholding after access %d is wrong: %+v", success, got)
		}
		clock.Advance(time.Second)
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	if n := firings(q, "host_mount_degraded"); n != 1 {
		t.Fatalf("expected only the stall to fire a degradation alert, got %d", n)
	}
}

func TestMountAccessStallFinishesBetweenSamples(t *testing.T) {
	q, clock := fixture(t)
	accessStarted, finishAccess := make(chan struct{}), make(chan struct{})
	p := hostMountProbe{
		root: "checkpoint", clock: clock, period: checkpointMetadataInterval,
		timing: probeTiming{base: 15 * time.Second},
		probe: func(_ string, progress func(), accessing func(bool)) mountAccessResult {
			accessing(true)
			close(accessStarted)
			select {
			case <-finishAccess:
			case <-t.Context().Done():
			}
			progress() // The filesystem call reports progress as it returns.
			accessing(false)
			return mountAccessResult{}
		},
	}
	p.sample(clock.Now(), nil)
	<-accessStarted
	clock.Advance(29 * time.Second)
	if got := p.sample(clock.Now(), nil); got.Reason != mountProbePending || got.OperationAgeSeconds != 29 {
		t.Fatalf("expected the access to be pending at 29 seconds, got %+v", got)
	}
	clock.Advance(2 * time.Second)
	close(finishAccess)
	completed := <-p.pending
	p.pending <- completed
	clock.Advance(time.Second)
	now := clock.Now()
	got := p.sample(now, nil)
	if got.Reason != mountProbeStalled || got.OperationAgeSeconds != 31 || p.recoveryRemaining != hostHealthConfirmation {
		t.Fatalf("expected the completed 31-second stall to require fresh recovery, got %+v with %d confirmations owed", got, p.recoveryRemaining)
	}
	m := machine("worker", "fake")
	m.HostHealth = &HostHealth{History: []HostHealthSample{{At: now, Mounts: []HostMountHealth{got}}}}
	check(t, q, m, nil)
	q.mu.Lock()
	defer q.mu.Unlock()
	events := alertsOf(q, "host_mount_degraded")
	if n := firings(q, "host_mount_degraded"); n != 1 || events[0].Reason != string(mountProbeStalled) {
		t.Fatalf("expected one degradation alert for the completed stall, got %d: %+v", n, events)
	}
}
