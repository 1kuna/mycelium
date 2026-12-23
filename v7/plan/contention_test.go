package plan

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"mycelium/v7/contract"
)

// Disk-heavy work goes where the disk is quiet when that finishes sooner.
// It still starts at once when the busy machine is its only choice, and
// work whose machine has shown no cost from disk traffic ignores it.
func TestDiskContentionSpreadsWorkWithoutHoldingIt(t *testing.T) {
	busy, quiet := node("a", 8, 32), node("b", 8, 32)
	busy.Sample.DiskRate = 1 << 30
	install := cpuJob("install", 1, 1)
	for id, d := range map[string]time.Duration{"a": 10 * time.Minute, "b": 12 * time.Minute} {
		known(&install, id, 0, d, 10*time.Second, 1)
	}
	place := func(cost float64, allowed ...string) *contract.Start {
		j := install
		j.Allowed, j.Estimates = allowed, map[contract.RouteKey]contract.Estimate{}
		for k, e := range install.Estimates {
			e.Slowdown, e.SlowdownRange = contract.Pressure{Disk: cost}, contract.Pressure{Disk: 1}
			j.Estimates[k] = e
		}
		return startOf(planChecked(t, snapshot([]contract.MachineView{busy, quiet}, j)), j.ID)
	}
	if st := place(0); st == nil || st.Machine != "a" {
		t.Fatalf("disk traffic with no measured cost moved the job: %+v", st)
	}
	if st := place(0.7); st == nil || st.Machine != "b" {
		t.Fatalf("want the quiet disk: %+v", st)
	}
	st := place(0.7, "a")
	if st == nil || st.Machine != "a" || !strings.Contains(st.Why, "disk load here adds about 10m") {
		t.Fatalf("want an immediate start that names the cost: %+v", st)
	}
}

// A slightly faster machine is a bad choice when the new job would slow
// long work already there by more than it gains.
func TestDelayToRunningWorkCounts(t *testing.T) {
	a, b := node("a", 8, 32), node("b", 8, 32)
	slow := func(j *contract.JobView) {
		for k, e := range j.Estimates {
			e.Slowdown, e.SlowdownRange = contract.Pressure{Cores: 0.05}, contract.Pressure{Cores: 8}
			e.Usual.Cores = 4
			j.Estimates[k] = e
		}
	}
	long := cpuJob("long", 4, 1)
	known(&long, "a", 0, 10*time.Hour, time.Minute, 1)
	slow(&long)
	run(&a, &long, t0)
	j := cpuJob("new", 4, 1)
	known(&j, "a", 0, 10*time.Minute, 10*time.Second, 1)
	known(&j, "b", 0, 14*time.Minute, 10*time.Second, 1)
	slow(&j)
	if st := startOf(planChecked(t, snapshot([]contract.MachineView{a, b}, long, j)), j.ID); st == nil || st.Machine != "b" {
		t.Fatalf("want the machine whose work it doesn't delay: %+v", st)
	}

	// Six delays too long to count must not add up to a saving.
	for _, cores := range []float64{0.05, 5, 50, 500} {
		slow := func(j *contract.JobView) {
			for _, id := range []string{"a", "b"} {
				known(j, id, 0, 10*time.Minute, 10*time.Second, 1)
				k := contract.RouteKey{Machine: id}
				e := j.Estimates[k]
				e.Slowdown, e.SlowdownRange = contract.Pressure{Cores: cores}, contract.Pressure{Cores: 24}
				j.Estimates[k] = e
			}
		}
		busy, empty := node("a", 32, 128), node("b", 32, 128)
		var jobs []contract.JobView
		for i := range 6 {
			long := cpuJob(fmt.Sprint("long", i), 4, 1)
			slow(&long)
			known(&long, "a", 0, 10*time.Hour, time.Minute, 1)
			run(&busy, &long, t0)
			jobs = append(jobs, long)
		}
		j := cpuJob("new", 4, 1)
		slow(&j)
		if st := startOf(planChecked(t, snapshot([]contract.MachineView{busy, empty}, append(jobs, j)...)), j.ID); st == nil || st.Machine != "b" {
			t.Errorf("at %v a core, want the empty machine: %+v", cores, st)
		}
	}
}
