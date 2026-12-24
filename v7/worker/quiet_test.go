package worker

import (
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

// A command is as late as the furthest it fell behind the pace it kept.
func TestPaceTellsALateStart(t *testing.T) {
	t.Parallel()
	for name, c := range map[string]struct {
		cores func(sec int) float64
		want  time.Duration
	}{
		"steady":              {func(int) float64 { return 0.5 }, 0},
		"reads first":         {func(s int) float64 { return map[bool]float64{true: 0.05, false: 1}[s < 150] }, 141 * time.Second},
		"loads, then reads":   {func(s int) float64 { return map[bool]float64{true: 0.05, false: 1}[s >= 5 && s < 155] }, 141 * time.Second},
		"reads now and again": {func(s int) float64 { return map[bool]float64{true: 0, false: 1}[s%20 < 10] }, 10 * time.Second},
	} {
		var p pace
		started, r := time.Now(), contract.AttemptReading{}
		for s := range 1800 {
			r.CPUSeconds += c.cores(s)
			if s >= 1000 && s < 1600 { // other work has the processors for ten minutes
				r.Waited += time.Second
				r.CPUSeconds -= c.cores(s)
			}
			p.observe(started, started.Add(time.Duration(s+1)*time.Second), r)
		}
		if got := p.late(); got == 0 || (got-c.want).Abs() > 2*time.Second {
			t.Errorf("%s: %v late, want %v", name, got, c.want)
		}
		if len(p.low) > 200 {
			t.Errorf("%s: keeps %d readings", name, len(p.low))
		}
	}
}
