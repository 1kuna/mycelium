package worker

import (
	"context"
	"testing"
	"time"

	"mycelium/v7/contract"
)

// A hung gate kept polling at a trickle of CPU for an hour (#1504). Real
// but slow work must not look like it.
func TestQuietTellsPollingFromSlowWork(t *testing.T) {
	start := time.Date(2026, 12, 22, 0, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		name string
		step func(n *signs) // each second after ten busy ones
		want time.Duration
	}{
		{"no signs at all", func(*signs) {}, time.Minute},
		{"others have the processors", func(n *signs) { n.waited += time.Second }, 0},
		{"a hundredth of its pace, and waiting for the rest", func(n *signs) { n.cpu, n.waited = n.cpu+0.01, n.waited+990*time.Millisecond }, 0},
		{"others have the processors, read a moment later", func(n *signs) { n.waited += 1003 * time.Millisecond }, 0},
		{"polling", func(n *signs) { n.cpu += 0.01 }, time.Minute},
		{"slower computing", func(n *signs) { n.cpu += 0.1 }, 0},
		{"disk only", func(n *signs) { n.disk++ }, 0},
		{"GPU only", func(n *signs) { n.devices++ }, 0},
		{"output only", func(n *signs) { n.output++ }, 0},
		{"progress file only", func(n *signs) { n.progress = n.at }, 0},
		{"saving only", func(n *signs) { n.save.Generation++ }, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var q quiet
			n := signs{at: start}
			q.observe(n)
			for range 10 {
				n.at, n.cpu = n.at.Add(time.Second), n.cpu+1
				q.observe(n)
			}
			var got time.Duration
			for range 60 {
				n.at = n.at.Add(time.Second)
				tc.step(&n)
				got = q.observe(n)
			}
			if got != tc.want || q.longest != tc.want {
				t.Fatalf("quiet for %v, longest %v, want %v", got, q.longest, tc.want)
			}
			n.at, n.cpu = n.at.Add(time.Second), n.cpu+1
			if got := q.observe(n); got != 0 {
				t.Fatalf("still quiet for %v after working again", got)
			}
		})
	}
}

// checkingEnvs runs one setup step until told to go on or stop.
type checkingEnvs struct {
	fakeEnvs
	tree contract.Process
	pass chan struct{}
}

func (e checkingEnvs) Prepare(ctx context.Context, req contract.EnvRequest) (contract.Activation, error) {
	var spec contract.ProcessSpec
	defer req.PrepareStep(&spec)()
	spec.Observe(e.tree)
	select {
	case <-e.pass:
		return e.fakeEnvs.Prepare(ctx, contract.EnvRequest{})
	case <-ctx.Done():
		return contract.Activation{}, ctx.Err()
	}
}

// The queue ends a setup that stopped working. The order can arrive after the
// setup went on, even after its command began, and must then stop nothing.
func TestOnlyASilentSetupEndsForStalling(t *testing.T) {
	h := newHarness(t)
	h.runner.waiting = true
	envs := checkingEnvs{tree: newProc(contract.AttemptRef{Job: "env-check"}, contract.AttemptDirs{}, h.ev), pass: make(chan struct{})}
	h.w.cfg.Envs = envs
	h.api.push(contract.CheckinReply{Directives: []contract.Directive{start(ref1, func(l *contract.Launch) {
		l.Variant.Environment = &contract.EnvironmentRecipe{Key: "env"}
	})}})
	h.cycle()
	attempt := func() (settingUp, stopping bool, quiet time.Duration) {
		h.w.mu.Lock()
		defer h.w.mu.Unlock()
		a := h.w.attempts[ref1]
		if a == nil {
			return false, true, 0
		}
		return a.settingUp && a.supervisor != nil, a.stop != nil, a.reading.Quiet
	}
	h.until(func() bool { up, _, _ := attempt(); return up }, false)
	cpu := 0.0
	minute := func(work float64) {
		cpu += work
		h.clock.Advance(time.Minute)
		h.prober.set(func(s *contract.Sample) {
			s.At = h.clock.Now()
			s.Attempts = []contract.AttemptReading{{Ref: ref1, CPUSeconds: cpu, Disk: &contract.DiskUse{}, Metered: true}}
		})
		h.cycle()
	}
	stalled := contract.CheckinReply{Directives: []contract.Directive{{Ref: ref1, Action: contract.ActStop, Cause: contract.StopSetup}}}
	minute(0)
	minute(8 * 60) // every core
	minute(6)      // then a tenth of one
	if _, _, quiet := attempt(); quiet != 0 {
		t.Fatalf("a slow step counts as silent for %v", quiet)
	}
	h.w.apply(stalled)
	if _, stopping, _ := attempt(); stopping {
		t.Fatal("a setup that went on was stopped")
	}
	for range 5 {
		minute(0)
	}
	if got := h.api.last().Sample.Attempts; len(got) != 1 || got[0].Quiet != 5*time.Minute {
		t.Fatalf("the queue heard %+v, want five silent minutes", got)
	}
	h.w.apply(stalled)
	if _, stopping, _ := attempt(); !stopping {
		t.Fatal("a silent setup was kept")
	}
	h.until(func() bool { _, done := h.api.result(); return done }, false)
	if r, _ := h.api.result(); r.Outcome != contract.OutcomePlanned || r.Cause == nil || r.Cause.Code != contract.CauseSetupStalled {
		t.Fatalf("it ended %s with %+v", r.Outcome, r.Cause)
	}
}
