package myce

import (
	"testing"
	"time"
)

func rankReclaimFleet(t *testing.T, q *Queue) (Machine, []Machine) {
	t.Helper()
	cuda := sharedUnifiedMachine()
	cuda.HostMemoryBudgetGB = 116
	cuda.HostAvailableMemoryGB = 116
	cuda.MemoryObservation.ReserveGB = 12
	cuda.Capabilities = append(cuda.Capabilities, pooledMemoryCapability, sampledMemoryCapability)
	xpu := m3Machine()
	xpu.ID, xpu.HostID, xpu.Session, xpu.GPU = "xpu", "xpu-host", "xpu-session", "xpu"
	xpu.CapabilityProfile.Accelerators[0].Type = "xpu"
	for i := range xpu.Devices {
		xpu.Devices[i].Platform = "xpu"
		xpu.Devices[i].MemoryMeasured = true
	}
	peers := []Machine{xpu}
	for _, id := range []string{"mac-a", "mac-b", "mac-c"} {
		mac := darwinRAMFixture(32)
		mac.ID, mac.HostID, mac.Session = id, id+"-host", id+"-session"
		mac.CapabilityProfile.MemoryLayout = "unified"
		peers = append(peers, mac)
	}
	for _, peer := range peers {
		machineCheck(t, q, peer)
	}
	var revision uint64
	if _, err := q.ChangeDeviceMaintenance(xpu.HostID, DeviceMaintenanceRequest{Action: "disable", Platform: "xpu", Identity: xpu.Devices[1].Identity, IfRevision: &revision}); err != nil {
		t.Fatal(err)
	}
	q.mu.Lock()
	enabled, disabled := xpu.Devices[0].machine(xpu), xpu.Devices[1].machine(xpu)
	correct := !q.deviceAdmissionBlocked(&enabled) && q.deviceAdmissionBlocked(&disabled)
	q.mu.Unlock()
	if !correct {
		t.Fatal("expected one of the two XPU cards disabled")
	}
	r5Check(t, q, cuda, r5RAM(116, 116))
	return cuda, peers
}

func rankReclaimCUDA(project, name string, measuredGB float64) Spec {
	s := sharedSpec("experiment", 0)
	s.Project, s.Name = project, name
	s.Needs.Platform = Platform{Required: []string{"cuda"}}
	s.Needs.MinHostMemoryGB = measuredGB
	return s
}

// Review fixture for #2660 (MY-68): a unified CUDA host beside an XPU host
// with one card disabled and three Macs, so every check-in plans releases for
// the CUDA waiter. It covers measured and cold waiters, oversized and equal
// weight, a paused waiter and a pause landing at the bound, a lower-tier
// non-resumable co-tenant, two waiters and an unstarted offer.
func TestRankReclaimFiveHostFixture(t *testing.T) {
	const enabled = true
	for _, mode := range []string{"measured", "cold", "oversized", "equal", "paused", "pause-at-bound", "mixed-tier", "two-waiters", "unstarted"} {
		t.Run(mode, func(t *testing.T) {
			q, clock := fixture(t)
			highWeight := 4.0
			if mode == "equal" {
				highWeight = 1
			}
			if mode == "mixed-tier" {
				p := PriorityPolicy{
					Version: 1,
					Tiers: []PriorityTier{
						{Name: "shared", Selectors: []string{"high/*", "low/*"}},
						{Name: "bottom", Selectors: []string{"*/*"}},
					},
					Projects: map[string]ProjectPolicy{"high": {Weight: 4}, "low": {Weight: 1}, "bottom": {Weight: 1, AllowedMachines: []string{"unified"}}},
				}
				if _, err := q.SetPriorityPolicy(0, p); err != nil {
					t.Fatal(err)
				}
			} else {
				weighProjects(q, map[string]float64{"high": highWeight, "low": 1})
			}
			cuda, peers := rankReclaimFleet(t, q)
			target := cuda.Devices[0].machine(cuda)
			lowSpec := rankReclaimCUDA("low", "holder", 26)
			q.currentMemoryEvidence().observeExpected(pooledEvidenceKey(&Job{Spec: lowSpec}, &target), 26)
			firstSpec := lowSpec
			if mode == "mixed-tier" {
				firstSpec = cpuSpec(1, 26)
				firstSpec.Project = "bottom"
				firstSpec.Needs.MinHostMemoryGB = 26
				q.currentMemoryEvidence().observeExpected(pooledEvidenceKey(&Job{Spec: firstSpec}, cpuMachineView(&cuda)), 26)
			}
			first := submit(t, q, firstSpec)
			var runs []*Job
			if mode == "unstarted" {
				offered := assignedJob(r5Check(t, q, cuda, r5RAM(116, 116)))
				if offered == nil || offered.ID != first.ID {
					t.Fatal("holder was not offered")
				}
				runs = append(runs, offered)
			} else {
				runs = append(runs, r5Start(t, q, r5Check(t, q, cuda, r5RAM(116, 116)), first.ID))
				second := submit(t, q, lowSpec)
				runs = append(runs, r5Start(t, q, r5Check(t, q, cuda, r5RAM(116, 116), runs...), second.ID))
			}
			gb := 70.0
			if mode == "oversized" {
				gb = 120
			}
			if mode == "unstarted" || mode == "mixed-tier" {
				gb = 100
			}
			highSpec := rankReclaimCUDA("high", "waiter", gb)
			if mode != "cold" {
				q.currentMemoryEvidence().observeExpected(pooledEvidenceKey(&Job{Spec: highSpec}, &target), gb)
			}
			high := submit(t, q, highSpec)
			if mode == "two-waiters" {
				submit(t, q, highSpec)
			}
			if mode == "paused" {
				pauseForTest(t, q, high.ID, nil)
			}
			var reply Reply
			tick := func() {
				for _, peer := range peers {
					if got := assignedJob(machineCheck(t, q, peer)); got != nil {
						t.Fatalf("CUDA-only job %s offered to %s", got.ID, peer.ID)
					}
				}
				if mode == "unstarted" {
					reply = r5Check(t, q, cuda, r5RAM(116, 116))
				} else {
					reply = r5Check(t, q, cuda, r5RAM(116, 116), runs...)
				}
			}
			if mode == "unstarted" {
				// Keep the offer within its retained start window while the demand ages.
				// Test the real Started fence separately under an aged demand.
				if err := q.update(func() error {
					q.touchJob(high.ID).WaitingSince = clock.Now().Add(-ProductionStartTimeout)
					return nil
				}); err != nil {
					t.Fatal(err)
				}
				tick()
				stop := storedTestJob(t, q, runs[0].ID)
				if (stop.State == "stopping") != enabled {
					t.Fatalf("expected reclaim=%t for unstarted offer, state=%s reason=%s", enabled, stop.State, stop.Reason)
				}
				if err := q.Started(result(runs[0], false)); (err != nil) != enabled {
					t.Fatalf("Started result=%v after reclaim=%t", err, enabled)
				}
				return
			}
			for i := range 15 {
				if i == 14 && mode == "pause-at-bound" {
					clock.Advance(9 * time.Second)
					tick()
					clock.Advance(time.Second)
					pauseForTest(t, q, high.ID, nil)
				} else {
					clock.Advance(10 * time.Second)
				}
				if i == 14 {
					reply = r5Check(t, q, cuda, r5RAM(116, 116), runs...)
					break
				}
				tick()
			}
			if got := assignedJob(reply); got != nil {
				t.Fatalf("admitted %s before exact stop release", got.ID)
			}
			stopping := func() (moved, kept []*Job) {
				for _, r := range runs {
					if storedTestJob(t, q, r.ID).State == "stopping" {
						moved = append(moved, r)
					} else {
						kept = append(kept, r)
					}
				}
				return
			}
			moved, kept := stopping()
			want := 0
			if enabled {
				switch mode {
				case "measured", "two-waiters":
					want = 1
				case "cold":
					want = 2
				}
			}
			if len(moved) != want {
				for _, r := range moved {
					stopped := storedTestJob(t, q, r.ID)
					t.Logf("stopped %s (resumable=%t): %s", r.Spec.Project, r.Spec.Resumable, stopped.Reason)
				}
				t.Fatalf("after threshold stopped %d holder(s), want %d", len(moved), want)
			}
			if want == 0 {
				return
			}
			t.Logf("at 150 s on first CUDA check-in, %d holder(s) stopping", len(moved))
			for _, peer := range peers {
				if got := assignedJob(machineCheck(t, q, peer)); got != nil {
					t.Fatalf("unexpected offer on peer %s: %s", peer.ID, got.ID)
				}
				if extra, _ := stopping(); len(extra) != want {
					t.Fatalf("a %s check-in at the same clock time grew stop set from %d to %d without a release", peer.ID, want, len(extra))
				}
			}
			clock.Advance(time.Second)
			tick()
			if got := assignedJob(reply); got != nil {
				t.Fatalf("admitted %s while stop still holds custody", got.ID)
			}
			if extra, _ := stopping(); len(extra) != want {
				t.Fatalf("next check-in grew stop set from %d to %d before any exact release", want, len(extra))
			}
			for _, r := range moved {
				finishInterrupted(t, q, r)
				j := storedTestJob(t, q, r.ID)
				if j.State != "queued" || j.InfrastructureRetries != 0 || j.Losses != 0 {
					t.Fatalf("move requeue charged or lost: %s, retries=%d losses=%d", j.State, j.InfrastructureRetries, j.Losses)
				}
			}
			if mode == "cold" {
				constrained := cuda
				observation := *constrained.MemoryObservation
				observation.UsedGB = 60
				constrained.MemoryObservation = &observation
				constrained.HostAvailableMemoryGB = 56
				if got := assignedJob(r5Check(t, q, constrained, r5RAM(116, 56), kept...)); got != nil && got.ID == high.ID {
					t.Fatal("offered the 70 GiB waiter with 56 GiB above reserve after exact release")
				}
			}
			assigned := assignedJob(r5Check(t, q, cuda, r5RAM(116, 116), kept...))
			if assigned == nil || storedTestJob(t, q, assigned.ID).Spec.Project != "high" {
				t.Fatalf("high waiter did not take the released target: %v", assigned)
			}
			if err := q.Started(result(assigned, false)); err != nil {
				t.Fatal(err)
			}
			finish(t, q, assigned, true)
			if mode == "two-waiters" {
				return
			}
			resumed := assignedJob(r5Check(t, q, cuda, r5RAM(116, 116), kept...))
			if resumed == nil || resumed.Attempt != 2 {
				t.Fatalf("lower-ranked job did not return on freed host: %v", resumed)
			}
			if err := q.Started(result(resumed, false)); err != nil {
				t.Fatal(err)
			}
			for _, r := range moved {
				if r.ID == resumed.ID {
					_ = q.Complete(result(r, true))
					got := storedTestJob(t, q, r.ID)
					if got.State != "running" || got.Attempt != resumed.Attempt {
						t.Fatalf("late old result clobbered attempt %d: %s", got.Attempt, got.State)
					}
				}
			}
		})
	}
}
