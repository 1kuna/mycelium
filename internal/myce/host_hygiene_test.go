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
		name    string
		period  time.Duration
		latency time.Duration
		err     error
		pending bool
		reason  string
		held    bool
	}{
		{name: "normal jitter", latency: 2300 * time.Microsecond},
		{name: "normal jitter with faster control", period: 100 * time.Millisecond, latency: 2300 * time.Microsecond},
		{name: "slow completion", latency: 2 * controlPeriod, reason: "mount_probe_slow"},
		{name: "slow pending probe", latency: 2 * controlPeriod, pending: true, reason: "mount_probe_slow"},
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
				}
				if !tc.pending {
					p.pending <- hostMountResult{latency: tc.latency, err: tc.err}
				}
				result := p.sample(now, baseline)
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
