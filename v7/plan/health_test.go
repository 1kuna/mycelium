package plan

import (
	"slices"
	"testing"
	"time"

	"mycelium/v7/contract"
)

func TestCapacityActionsUseOtherwiseRunnableRoutes(t *testing.T) {
	memory := node("personal", 8, 32)
	memory.Inventory.Personal = true
	memory.Sample.Owner.Personal = true
	memory.Sample.Pools[0].FreeBytes = 3 * gb
	memory.Sample.Pools[0].ReserveBytes = 2 * gb
	memory.Sample.Pools[0].OwnersPeakBytes = 20 * gb
	disk := node("disk", 8, 32)
	disk.Sample.Disk[0].RoomBytes = 2 * gb
	port := node("port", 8, 32, card{"xpu:0", "xpu", 24})
	owner := node("off", 8, 32)
	owner.Sample.Owner.Personal, owner.Lending = true, false
	memJob := cpuJob("memory-job", 1, 16)
	memJob.PinHost = memory.ID
	diskJob := cpuJob("disk-job", 1, 4)
	diskJob.PinHost = disk.ID
	diskJob.Variants[0].MinScratch = 5 * gb
	portJob := cardJob("port-job", "cuda", 1, 1, 2, 4)
	ownerJob := cpuJob("owner-job", 1, 4)
	ownerJob.PinHost = owner.ID
	blocked := cpuJob("also-needs-cpu", 9, 16)
	blocked.PinHost = memory.ID
	p := planChecked(t, snapshot([]contract.MachineView{memory, disk, port, owner}, memJob, diskJob, portJob, ownerJob, blocked))
	for _, want := range []struct {
		machine, job, cause string
		bytes               uint64
	}{
		{"personal", "memory-job", "memory", 15 * gb},
		{"disk", "disk-job", "storage_floor", 3 * gb},
		{"port", "port-job", "missing_variant", 0},
		{"off", "owner-job", "owner_busy", 0},
	} {
		if !slices.ContainsFunc(p.Capacity, func(a contract.CapacityAction) bool {
			return a.Machine == want.machine && a.Job == want.job && a.Cause == want.cause && a.Bytes == want.bytes
		}) {
			t.Errorf("missing %+v in %+v", want, p.Capacity)
		}
	}
	if slices.ContainsFunc(p.Capacity, func(a contract.CapacityAction) bool { return a.Job == blocked.ID }) {
		t.Errorf("an action that leaves a CPU blocker was counted: %+v", p.Capacity)
	}
}

// Reclaiming disk cannot open the route while another attempt still
// holds the cores, even when that attempt has a known finish time.
func TestCapacityAdviceRequiresRoomNow(t *testing.T) {
	m := node("a", 4, 32)
	m.Sample.Disk[0].RoomBytes = 0
	busy := cpuJob("busy", 3, 4)
	known(&busy, m.ID, 0, time.Hour, time.Minute, 1)
	run(&m, &busy, t0.Add(-time.Minute))
	j := cpuJob("waiting", 2, 4)
	j.Variants[0].MinScratch = gb
	p := planChecked(t, snapshot([]contract.MachineView{m}, busy, j))
	if len(p.Capacity) != 0 {
		t.Fatalf("a disk sweep would still leave the job waiting: %+v", p.Capacity)
	}
	j.Variants[0].CPUCores = 1
	p = planChecked(t, snapshot([]contract.MachineView{m}, busy, j))
	if len(p.Capacity) != 1 || p.Capacity[0].Cause != contract.CapacityDisk || p.Capacity[0].Bytes != gb {
		t.Fatalf("expected a disk sweep to allow an immediate start: %+v", p.Capacity)
	}
}

func TestReplicaRoomReportsMissingReading(t *testing.T) {
	m := node("gpu", 8, 64, card{"xpu:0", "xpu", 24}, card{"xpu:1", "xpu", 24})
	m.Sample.Pools = m.Sample.Pools[:2] // RAM and the first card only.
	j := cardJob("replica", "xpu", 1, 1, 4, 16)
	j.Class, j.Group, j.Replica = "interactive", "set", true
	p := planChecked(t, snapshot([]contract.MachineView{m}, j))
	if st := startOf(p, j.ID); st == nil || !slices.Equal(st.Devices, []string{"xpu:0"}) {
		t.Fatalf("expected placement on measured card, got %+v", st)
	}
	key := contract.ReplicaLocation{Parent: j.Group, Machine: m.ID, Device: "xpu:1"}
	if got := p.ReplicaReasons[key]; got != "needs a current memory reading" {
		t.Fatalf("unmeasured card: %q", got)
	}
}

func TestReplicaRoomUsesWholeShardSet(t *testing.T) {
	m := node("gpu", 8, 64, card{"xpu:0", "xpu", 24}, card{"xpu:1", "xpu", 24})
	j := cardJob("replica", "xpu", 1, 1, 4, 40)
	j.Class, j.Group, j.Replica = "interactive", "set", true
	j.Variants[0].Shardable = true
	// The copy is on another machine. Both empty cards here can host it together.
	other := node("other", 8, 64, card{"xpu:0", "xpu", 48})
	run(&other, &j, t0.Add(-time.Minute), "xpu:0")
	p := planChecked(t, snapshot([]contract.MachineView{other, m}, j))
	for _, d := range m.Inventory.Devices {
		key := contract.ReplicaLocation{Parent: j.Group, Machine: m.ID, Device: d.ID}
		if got := p.ReplicaReasons[key]; got != "available after placement" {
			t.Errorf("shard on %s: %q", d.ID, got)
		}
	}
}

func TestShardedOpportunitiesRespectFences(t *testing.T) {
	m := node("gpu", 8, 64, card{"xpu:0", "xpu", 16}, card{"xpu:1", "xpu", 16}, card{"xpu:2", "xpu", 16})
	j := cardJob("port", "cuda", 1, 1, 4, 24)
	j.Variants[0].Shardable = true
	slots := func(jobs ...contract.JobView) []string {
		p := planChecked(t, snapshot([]contract.MachineView{m}, jobs...))
		var ids []string
		for _, slot := range p.Idle {
			if slot.Job == j.ID && slot.Opportunity && slot.Slot != "cpu" {
				ids = append(ids, slot.Slot)
			}
		}
		return ids
	}
	if got := slots(j); !slices.Equal(got, []string{"xpu:0", "xpu:1", "xpu:2"}) {
		t.Fatalf("any two cards can share the load, got %v", got)
	}
	busy := cpuJob("busy", 4, 4)
	run(&m, &busy, t0.Add(-time.Minute))
	head := cardJob("head", "xpu", 1, 6, 4, 16)
	head.PinDevice = "xpu:0"
	if got := slots(busy, head, j); !slices.Equal(got, []string{"xpu:1", "xpu:2"}) {
		t.Fatalf("the head needs its pinned card after CPU release, got %v", got)
	}
}

func TestIdleDeviceShowsRankedLocalObstaclesAndOneChange(t *testing.T) {
	m := node("gpu", 8, 64, card{"xpu:0", "xpu", 24}, card{"xpu:1", "xpu", 24})
	holder := cpuJob("holder", 4, 2)
	run(&m, &holder, t0.Add(-time.Minute))

	head := cardJob("head", "xpu", 1, 6, 2, 4)
	head.Priority, head.PinDevice = "urgent", "xpu:0"
	head.Variants[0].Exclusive = true
	dependent := cardJob("dependent", "xpu", 1, 1, 2, 4)
	dependent.Ready, dependent.Upstream = false, holder.ID
	protected := cardJob("protected", "xpu", 1, 1, 2, 4)
	protected.PinDevice = "xpu:0"
	port := cardJob("port", "cuda", 1, 1, 2, 4)
	p := planChecked(t, snapshot([]contract.MachineView{m}, holder, head, dependent, protected, port))
	card0, card1 := p.DeviceFits[1], p.DeviceFits[2]
	want := []contract.DeviceObstacle{
		{Kind: contract.DeviceShortage, Job: head.ID, Code: contract.ReasonWaitingForRoom, Detail: "cores: needs 6.0, 4.0 free"},
		{Kind: contract.DeviceDependency, Job: dependent.ID, Code: contract.ReasonUpstream, Detail: holder.ID},
		{Kind: contract.DeviceBackend, Job: port.ID, Code: missingVariant, Detail: "no variant for xpu"},
		{Kind: contract.DeviceProtected, Job: protected.ID, Code: contract.ReasonBehindHigher, Detail: "behind " + head.ID},
	}
	if card0.Slot != "xpu:0" || card0.Job != "" || card0.Change != nil || !slices.Equal(card0.Obstacles, want) {
		t.Fatalf("protected card: %+v", card0)
	}
	if card1.Slot != "xpu:1" || card1.Job != "" || card1.Change == nil || card1.Change.Job != port.ID ||
		card1.Change.Cause != contract.CapacityVariant {
		t.Fatalf("unused card should have one tested capacity change: %+v", card1)
	}
}

func TestIdleDeviceSeparatesPolicyAndDependenciesFromMissingBackends(t *testing.T) {
	m := node("idle", 8, 64, card{"metal:0", "metal", 24})
	held := cardJob("customer", "xpu", 1, 1, 2, 4)
	held.Class, held.Allowed = "production", []string{"other"}
	held.Ready, held.Upstream = false, "producer"
	dependent := cardJob("dependent", "xpu", 1, 1, 2, 4)
	dependent.Ready, dependent.Upstream = false, "producer"
	port := cardJob("portable", "cuda", 1, 1, 2, 4)
	s := snapshot([]contract.MachineView{m}, held, dependent, port)
	s.Policy.ClassAllow = map[string]map[string][]string{"p": {"production": {"other"}}}
	p := planChecked(t, s)
	card := p.DeviceFits[1]
	want := []contract.DeviceObstacle{
		{Kind: contract.DeviceConstraint, Job: held.ID, Detail: "outside the project's production machine allow-list"},
		{Kind: contract.DeviceDependency, Job: dependent.ID, Code: contract.ReasonUpstream, Detail: "producer"},
		{Kind: contract.DeviceBackend, Job: port.ID, Code: missingVariant, Detail: "no variant for metal"},
	}
	if !slices.Equal(card.Obstacles, want) || card.Change == nil || card.Change.Job != port.ID || len(p.Starts) != 0 {
		t.Fatalf("idle explanation: %+v, starts: %v", card, p.Starts)
	}
}

func TestIdleSlotReasonIsTheNearestToSolved(t *testing.T) {
	big := cpuJob("big", 2, 60)
	pinned := cpuJob("pinned", 1, 1)
	pinned.Allowed = []string{"other"}
	mac := cpuJob("mac", 1, 1)
	mac.Variants[0].Target.OS, mac.Variants[0].Target.Arch = "darwin", "arm64"
	anySystem := cpuJob("any-system", 20, 1)
	anySystem.Variants[0].Target.OS, anySystem.Variants[0].Target.Arch = "", ""
	other := cardJob("other-gpu", "cuda", 1, 1, 1, 4)
	blocked := cpuJob("blocked", 1, 1)
	blocked.Ready = false
	for _, c := range []struct {
		name     string
		jobs     []contract.JobView
		cpu, gpu string
	}{
		{"nothing ready", []contract.JobView{blocked}, "", ""},
		{"another GPU type", []contract.JobView{other}, "", contract.IdleOtherGPU},
		{"another system", []contract.JobView{mac}, contract.CapacityVariant, ""},
		{"any system, too few cores", []contract.JobView{anySystem}, contract.IdleRequirement, ""},
		{"pin before variant", []contract.JobView{mac, pinned}, contract.CapacityPin, ""},
		{"memory before pin", []contract.JobView{mac, pinned, big, other}, contract.CapacityMemory, contract.IdleOtherGPU},
	} {
		m := node("gpu", 8, 64, card{"xpu:0", "xpu", 24})
		holder := cpuJob("holder", 2, 10)
		run(&m, &holder, t0.Add(-time.Minute))
		p := planChecked(t, snapshot([]contract.MachineView{m}, append([]contract.JobView{holder}, c.jobs...)...))
		if got := p.DeviceFits; len(got) != 2 || got[0].Reason != c.cpu || got[1].Reason != c.gpu {
			t.Errorf("%s: %+v", c.name, got)
		}
	}
}

func TestIdleDeviceNamesFirstFeasibleMissedStart(t *testing.T) {
	m := node("gpu", 8, 64, card{"xpu:0", "xpu", 24}, card{"xpu:1", "xpu", 24})
	holder := cardJob("holder", "xpu", 1, 1, 2, 4)
	run(&m, &holder, t0.Add(-time.Minute), "xpu:1")
	limited := cardJob("limited", "xpu", 1, 1, 2, 4)
	limited.Project, limited.Priority = "limited", "urgent"
	high := cardJob("high", "xpu", 1, 1, 2, 4)
	low := cardJob("low", "xpu", 1, 1, 2, 4)
	low.Priority = "low"
	s := snapshot([]contract.MachineView{m}, holder, low, high, limited)
	s.Policy.Limits = map[string]int{limited.Project: 0}
	p := newPass(&s)
	// Inject a scheduler omission after the highest-ranked job hits its limit.
	p.place(p.jobs[limited.ID])
	ledger, reports := p.idle(nil)
	card := reports[1]
	if card.Job != high.ID || len(card.Obstacles) != 2 || card.Obstacles[0].Code != contract.ReasonProjectLimit ||
		card.Obstacles[1].Kind != contract.DeviceDefect || card.Obstacles[1].Job != high.ID {
		t.Fatalf("omitted start should name the highest-ranked feasible job: %+v", card)
	}
	if card.Reason != contract.IdleSeemedToFit {
		t.Errorf("a missed start was charged to %q", card.Reason)
	}
	if len(ledger) != 2 {
		t.Fatalf("expected idle and shareable slots: %+v", ledger)
	}
	for _, slot := range ledger {
		if slot.Job != high.ID || slot.Legitimate {
			t.Errorf("project limit hid missed start on %s: %+v", slot.Slot, slot)
		}
	}

	for i := range s.Jobs {
		s.Jobs[i].LegacyPlan = true
	}
	p = newPass(&s)
	p.place(p.jobs[limited.ID])
	legacy, reports := p.idle(nil)
	if len(legacy) != 2 || legacy[0].Job != limited.ID || legacy[1].Job != limited.ID {
		t.Fatalf("legacy replay changed the first fitting wait: %+v", legacy)
	}
	for _, slot := range reports {
		if slot.Reason != "" {
			t.Errorf("a replicated plan gained a reason its committed bytes lack: %+v", slot)
		}
	}
	s.Machines[0].Sample.Pools = nil
	p = newPass(&s)
	if _, reports = p.idle(nil); len(reports) != 0 {
		t.Errorf("a replicated plan reported a machine without a memory reading: %+v", reports)
	}
}
