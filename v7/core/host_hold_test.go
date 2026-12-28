package core

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/store"
)

func timedHold(r *rig, only ...string) contract.HostOff {
	return contract.HostOff{Machine: "worker", Action: "hold", Hold: &contract.HostHold{Reason: "release test", Until: r.clock.Now().Add(time.Minute), Only: only}}
}

func TestTimedHostHold(t *testing.T) {
	ctx := t.Context()
	r := liveRig(t)
	w := r.station("worker")
	w.report(t)
	request := timedHold(r, "p", "other/eval", "other/ci", "*/interactive")
	first, err := r.SetHostOff(ctx, request)
	must(t, err)
	id := first.Holds[0].ID
	s := spec("test")
	s.Project = "new-clone"
	j := r.queue(t, s)
	check := func(j contract.Job) {
		t.Helper()
		if j.Hold == nil || j.Hold.Code != contract.ReasonMachineOff || j.Hold.By == nil || !j.Hold.By.Equal(request.Hold.Until) || !strings.Contains(j.Hold.Detail, id) || !strings.Contains(j.Hold.Detail, request.Hold.Reason) {
			t.Fatalf("wrong wait for %s: %+v", j.ID, j.Hold)
		}
	}
	check(j)
	for range 3 {
		r.plan(t)
		w.idle(t)
		check(r.read(t, j.ID))
	}
	if got := r.read(t, j.ID); got.Attempt != 0 {
		t.Fatalf("repeated grant: %d", got.Attempt)
	}
	r.restart(t)
	w.report(t)
	r.plan(t)
	check(r.read(t, j.ID))
	r.clock.Advance(-time.Second)
	r.plan(t)
	w.idle(t)
	r.clock.Advance(request.Hold.Until.Sub(r.clock.Now()))
	w.report(t)
	must(t, r.Tick(ctx))
	if got := w.start(t); got.Job != j.ID || got.Attempt != 1 {
		t.Fatal(got)
	}
	r.clock.Advance(-time.Second)
	r.restart(t)
	state, err := r.HostState(ctx, "worker")
	must(t, err)
	if len(state.Holds) != 0 {
		t.Fatal("expired hold revived", state)
	}
}

func TestTimedHostExceptions(t *testing.T) {
	for _, tc := range []struct {
		project, class string
		ok             bool
	}{
		{"p", "test", true}, {"p", "batch", true}, {"other", "ci", true}, {"other", "eval", true}, {"other", "test", false}, {"unknown", "interactive", true}, {"unknown", "production", true}, {"unknown", "test", false},
	} {
		t.Run(tc.project+"/"+tc.class, func(t *testing.T) {
			r := liveRig(t)
			w := r.station("worker")
			w.report(t)
			_, err := r.SetHostOff(t.Context(), timedHold(r, "p", "other/eval", "other/ci", "*/interactive"))
			must(t, err)
			s := spec("test")
			s.Project, s.Class = tc.project, tc.class
			j := r.queue(t, s)
			r.plan(t)
			if tc.ok {
				if got := w.start(t); got.Job != j.ID {
					t.Fatal(got)
				}
			} else {
				w.idle(t)
			}
		})
	}
}

func TestTimedHostProductionAndOverlap(t *testing.T) {
	ctx := t.Context()
	r := liveRig(t)
	w := r.station("worker")
	w.report(t)
	req := timedHold(r)
	req.Hold.Until = time.Time{}
	if _, err := r.SetHostOff(ctx, req); err == nil {
		t.Fatal("missing end accepted")
	}
	req = timedHold(r)
	req.Hold.BlockProduction = true
	if _, err := r.SetHostOff(ctx, req); err == nil || !strings.Contains(err.Error(), "only production machine") {
		t.Fatal(err)
	}
	req.Yes = true
	first, err := r.SetHostOff(ctx, req)
	must(t, err)
	second := timedHold(r, "p")
	second.Hold.Until = second.Hold.Until.Add(time.Hour)
	_, err = r.SetHostOff(ctx, second)
	must(t, err)
	// A legacy client turning maintenance off must not remove either hold.
	state, err := r.SetHostOff(ctx, contract.HostOff{Machine: "worker"})
	must(t, err)
	if len(state.Holds) != 2 {
		t.Fatal(state)
	}
	s := spec("test")
	s.Class = "production"
	j := r.queue(t, s)
	w.idle(t)
	if j.Hold == nil || !strings.Contains(j.Hold.Detail, first.Holds[0].ID) {
		t.Fatal(j.Hold)
	}
	left, err := r.SetHostOff(ctx, contract.HostOff{Machine: "worker", Action: "lift", Lift: first.Holds[0].ID})
	must(t, err)
	if len(left.Holds) != 1 || left.Holds[0].ID != state.Holds[1].ID {
		t.Fatal(left)
	}
	r.plan(t)
	if got := w.start(t); got.Job != j.ID {
		t.Fatal(got)
	}
}

func TestTimedHostReroutesUnsentOnly(t *testing.T) {
	r := liveRig(t)
	w, peer := r.station("worker"), r.station("peer")
	w.report(t)
	s := spec("active")
	s.Needs.CPUCores, s.Needs.MemoryGB = 1, 1
	r.queue(t, s)
	r.plan(t)
	active := w.start(t)
	w.report(t, running(active))
	s.Run.Command = []string{"next"}
	j := r.queue(t, s)
	r.plan(t)
	if got := r.read(t, j.ID); got.Attempt != 1 {
		t.Fatal("missing initial grant")
	}
	peer.report(t)
	_, err := r.SetHostOff(t.Context(), timedHold(r))
	must(t, err)
	if reply := w.idle(t, running(active)); find(reply, contract.ActStop) != nil || len(reply.Stale) > 0 {
		t.Fatal(reply)
	}
	r.react(t)
	if got := peer.start(t); got.Job != j.ID {
		t.Fatal(got)
	}
}

func TestTimedHostOnlyExplainsMatchingRoutes(t *testing.T) {
	r := liveRig(t)
	w, peer := r.station("worker"), r.station("peer")
	w.report(t)
	peer.report(t)
	_, err := r.SetHostOff(t.Context(), timedHold(r))
	must(t, err)
	s := spec("portable")
	j := r.queue(t, s)
	if j.Hold != nil && j.Hold.Code == contract.ReasonMachineOff {
		t.Fatal("receipt blamed a hold with an open route")
	}
	if got := peer.start(t); got.Job != j.ID {
		t.Fatal(got)
	}
	w.idle(t)
	s.AllowedMachines = []string{"peer"}
	s.Run.Command = []string{"pinned"}
	s.Needs.CPUCores = 8
	pinned := r.queue(t, s)
	if pinned.Hold != nil && pinned.Hold.Code == contract.ReasonMachineOff {
		t.Fatal("unrelated hold on receipt")
	}
	r.plan(t)
	pinned = r.read(t, pinned.ID)
	if pinned.Hold == nil || pinned.Hold.Code == contract.ReasonMachineOff {
		t.Fatalf("wrong cause for the busy peer: %+v", pinned.Hold)
	}
}

func TestTimedHostRejoin(t *testing.T) {
	r := liveRig(t)
	w := r.station("worker")
	w.report(t)
	state, err := r.SetHostOff(t.Context(), timedHold(r))
	must(t, err)
	r.clock.Advance(30 * time.Second)
	if _, err = r.Leave(t.Context(), "worker", false); err != nil {
		t.Fatal(err)
	}
	if _, err = r.HostState(t.Context(), "worker"); err == nil {
		t.Fatal("inventory did not retire")
	}
	r.restart(t)
	r.station("worker").report(t)
	got, err := r.HostState(t.Context(), "worker")
	must(t, err)
	if len(got.Holds) != 1 || got.Holds[0].ID != state.Holds[0].ID {
		t.Fatal("lost hold across departure", got.Holds)
	}
}

func TestTimedHostOlderMachineWriter(t *testing.T) {
	r := liveRig(t)
	r.station("worker").report(t)
	state, err := r.SetHostOff(t.Context(), timedHold(r))
	must(t, err)
	// A previous queue rewrites the machine record with only fields it knows.
	raw, err := json.Marshal(r.q.machines["worker"].rec)
	must(t, err)
	var old map[string]json.RawMessage
	must(t, json.Unmarshal(raw, &old))
	delete(old, "holds")
	_, err = r.q.db.Write(func(tx *store.Tx) error { return tx.Put(store.Machines, "worker", old) })
	must(t, err)
	r.restart(t)
	got, err := r.HostState(t.Context(), "worker")
	must(t, err)
	if len(got.Holds) != 1 || got.Holds[0].ID != state.Holds[0].ID {
		t.Fatal("old queue erased hold", got.Holds)
	}
}

func TestTimedHostHoldAllowsSharedBuild(t *testing.T) {
	t.Parallel()
	r := liveRig(t)
	w := r.station("worker")
	w.Inventory.WheelImages, w.Inventory.IsolatedEnvironmentBuilds = true, "ready"
	w.Prewarm, w.PrewarmReceipts = true, true
	w.Sample.DiskAt = t0
	w.Sample.Disk = []contract.DiskVolume{{ID: "root", StateRoot: true, CacheRoot: true,
		TotalBytes: 48 << 30, FreeBytes: 48 << 30, RoomBytes: 16 << 30, LentBytes: 16 << 30}}
	w.report(t)
	_, err := r.SetHostOff(t.Context(), timedHold(r, "allowed/eval"))
	must(t, err)

	s := isolatedStagingSpec(t)
	s.Project, s.Class = "blocked", "eval"
	blocked := r.queue(t, s)
	s.Project = "allowed"
	allowed := r.queue(t, s)
	r.plan(t)

	view, err := r.View(t.Context())
	must(t, err)
	builds := view.Plan.Builds[w.Machine]
	if len(builds) != 1 || builds[0].Lead != allowed.ID || len(builds[0].Jobs) != 1 {
		t.Fatalf("want only the allowed job to claim the shared build, got %+v", builds)
	}
	if j := r.read(t, blocked.ID); j.Hold == nil || j.Hold.Code != contract.ReasonMachineOff {
		t.Fatalf("want the other job held, got %+v", j.Hold)
	}
	want := builds[0].Recipe.Key

	w.Incomplete = true
	if reply := w.idle(t); reply.PrepareKey != "" {
		t.Fatal("offered the build on an incomplete check-in")
	}
	if j := r.read(t, allowed.ID); j.Hold == nil || !strings.Contains(j.Hold.Detail, "complete worker check-in") {
		t.Fatalf("want delivery blocker in status, got %+v", j.Hold)
	}

	w.Incomplete = false
	if reply := w.idle(t); reply.PrepareKey != want || reply.PrepareID == "" {
		t.Fatalf("planned build %q never reached the idle worker: %+v", want, reply)
	}
	if j := r.read(t, allowed.ID); j.Hold == nil || strings.Contains(j.Hold.Detail, "complete worker check-in") {
		t.Fatalf("want the delivery blocker cleared, got %+v", j.Hold)
	}
}
