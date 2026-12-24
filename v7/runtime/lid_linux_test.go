package runtime

import (
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"mycelium/v7/contract"
)

func lidRunner(t *testing.T) (*Runner, string) {
	t.Helper()
	r := New(Config{Slice: testSlice()}).(*Runner)
	if err := r.init(); err != nil {
		t.Fatal(err)
	}
	slice := r.host.(linuxHost).slice
	if slice == "" {
		t.Skip("no control groups here")
	}
	return r, slice
}

// Under one limit for all work of unknown size, a job that outgrows it goes as
// a whole, and nothing else does.
func TestTheLidTakesOneWholeJob(t *testing.T) {
	r, slice := lidRunner(t)
	if err := r.SetLid(256 << 20); err != nil {
		t.Fatal(err)
	}
	job := func(lid bool, script string) contract.Process {
		s := spec(t, script)
		s.Lid, s.OOMScoreAdj = lid, 1000
		return start(t, r, s)
	}
	outside := job(false, "sleep 60")
	small := job(true, "sleep 60")
	grows := job(true, "sleep 61 & sleep 61 & sleep 1; tail /dev/zero & wait; sleep 61")
	pids, err := grows.(*process).g.members()
	if err != nil {
		t.Fatal(err)
	}
	if e := waitExitOf(t, grows); !e.OOM || e.MemoryLimitHit {
		t.Fatalf("exit %+v, want it out of memory, but not at a limit of its own", e)
	}
	for _, pid := range pids {
		if f, err := statFields(pid); err == nil && f[0] != "Z" {
			t.Errorf("process %d of the job is left: %v", pid, f)
		}
	}
	for name, p := range map[string]contract.Process{"outside": outside, "under the lid": small} {
		if left, err := p.(*process).g.members(); err != nil || len(left) == 0 {
			t.Errorf("the job %s is gone too: %v, %v", name, left, err)
		}
	}
	events, err := (&cgroupGroup{path: filepath.Join(slice, lidName)}).keyed("memory.events")
	if err != nil || events["oom_group_kill"] != 1 {
		t.Errorf("events %v, %v, want one job killed", events, err)
	}
}

// Twenty jobs in one group would share what a single neighbour gets. The group
// has the sum of their shares, so each gets what it would on its own.
func TestJobsUnderTheLidKeepTheirShare(t *testing.T) {
	r, slice := lidRunner(t)
	if err := r.SetLid(1 << 30); err != nil {
		t.Fatal(err)
	}
	weight := func(group string) int {
		t.Helper()
		data, err := os.ReadFile(filepath.Join(slice, group, "cpu.weight"))
		if err != nil {
			t.Fatal(err)
		}
		n, _ := strconv.Atoi(strings.TrimSpace(string(data)))
		return n
	}
	ref := func(i int) contract.AttemptRef { return contract.AttemptRef{Job: fmt.Sprint("share-", i), Attempt: 1} }
	var all []contract.Process
	for i := range 21 {
		s := spec(t, "sleep 60")
		s.Ref, s.Lid, s.Cores, s.Share = ref(i), i > 0, 1, 40
		all = append(all, start(t, r, s))
	}
	one := weight(attemptCgroup(ref(0)))
	if lid := weight(lidName); lid != 20*one {
		t.Errorf("the lid weighs %d, want 20 times %d", lid, one)
	}
	for _, p := range all[2:] {
		if err := p.Kill(); err != nil {
			t.Fatal(err)
		}
		waitExitOf(t, p)
	}
	if lid := weight(lidName); lid != one {
		t.Errorf("the lid weighs %d with one job left, want %d", lid, one)
	}
}
