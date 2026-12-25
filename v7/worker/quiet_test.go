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

// steps runs the setup steps it is given, each until the next.
type steps struct {
	fakeEnvs
	next chan bool // whether it is a check
	runs chan struct{}
	tree contract.Process
}

func (e steps) Prepare(ctx context.Context, req contract.EnvRequest) (contract.Activation, error) {
	done := func() {}
	defer func() { done() }()
	for {
		select {
		case check := <-e.next:
			done()
			spec := contract.ProcessSpec{Check: check}
			done = req.PrepareStep(&spec)
			spec.Observe(e.tree)
			e.runs <- struct{}{}
		case <-ctx.Done():
			return contract.Activation{}, ctx.Err()
		}
	}
}

// The queue ends a check that stopped working. Its order can arrive after the
// check went on, or in the next step, and must then stop nothing. An installer
// can wait for another job's build, so its silence is never reported.
func TestOnlyASilentCheckEndsForHanging(t *testing.T) {
	h := newHarness(t)
	envs := steps{next: make(chan bool), runs: make(chan struct{}), tree: newProc(contract.AttemptRef{Job: "env-step"}, contract.AttemptDirs{}, h.ev)}
	h.w.cfg.Envs = envs
	h.api.push(contract.CheckinReply{Directives: []contract.Directive{start(ref1, func(l *contract.Launch) {
		l.Variant.Environment = &contract.EnvironmentRecipe{Key: "env"}
	})}})
	h.cycle()
	stopping := func() bool {
		h.w.mu.Lock()
		defer h.w.mu.Unlock()
		a := h.w.attempts[ref1]
		return a == nil || a.stop != nil
	}
	step := func(check bool) {
		envs.next <- check
		<-envs.runs
	}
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
	silent := func(want time.Duration) {
		t.Helper()
		if got := h.api.last().Sample.Attempts; len(got) != 1 || got[0].Quiet != want {
			t.Fatalf("the queue heard %+v, want %v of silence", got, want)
		}
	}
	order := func(quiet time.Duration) {
		h.w.apply(contract.CheckinReply{Directives: []contract.Directive{{Ref: ref1, Action: contract.ActStop, Cause: contract.StopSetup, Quiet: quiet}}})
	}
	step(false)
	for range 6 {
		minute(0)
	}
	silent(0)
	step(true)
	minute(0)
	minute(8 * 60) // every core
	minute(6)      // then a tenth of one
	silent(0)
	for range 5 {
		minute(0)
	}
	silent(5 * time.Minute)
	step(true)
	if order(5 * time.Minute); stopping() {
		t.Fatal("a new check ended for the silence of the last step")
	}
	minute(0)
	minute(0)
	silent(time.Minute)
	if order(5 * time.Minute); stopping() {
		t.Fatal("a new check ended for an order meant for the last step")
	}
	for range 4 {
		minute(0)
	}
	if order(5 * time.Minute); !stopping() {
		t.Fatal("a silent check was kept")
	}
	h.until(func() bool { _, done := h.api.result(); return done }, false)
	if r, _ := h.api.result(); r.Outcome != contract.OutcomePlanned || r.Cause == nil || r.Cause.Code != contract.CauseSetupStalled {
		t.Fatalf("it ended %s with %+v", r.Outcome, r.Cause)
	}
}
