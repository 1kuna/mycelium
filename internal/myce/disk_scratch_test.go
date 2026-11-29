package myce

import (
	"strings"
	"testing"
	"time"
)

func TestDiskHeadroomAttributesScratchMinimum(t *testing.T) {
	q, clock := fixture(t)
	m := reportDisk(t, machine("worker", "fake", "host"), clock, "volume",
		[]string{"data", "environment", "file-cache", "model-cache"}, 994610155520, 75639463936)
	check(t, q, m, nil)
	s := spec("experiment")
	s.Disk = &DiskNeeds{ScratchBytes: 90 << 30}
	s.Files = FileManifest{".myce-source.tar": {SHA256: strings.Repeat("a", 64), SizeBytes: 857358}}
	s.SharedInputs = map[string]SharedInput{
		"assets": {SHA256: strings.Repeat("b", 64), SizeBytes: 1426373243},
	}
	j := &Job{Spec: s}
	q.mu.Lock()
	defer q.mu.Unlock()
	if reason := q.diskHeadroomReason(j, q.s.Machines[m.ID]); reason != "" {
		t.Fatalf("scratch hint blocked the baseline: %s", reason)
	}
	if q.diskHintsFit(j, q.s.Machines[m.ID]) {
		t.Fatal("host preferred despite lacking enough room for the hint")
	}
	j.Spec.Disk.MinScratchBytes = j.Spec.Disk.ScratchBytes
	reason := q.diskHeadroomReason(j, q.s.Machines[m.ID])
	for _, part := range []string{
		"91.3 GiB needed, 61.2 GiB free",
		"floor=9946101555 bytes need=98064852119 bytes",
		"hard disk.min_scratch_bytes=96636764160 bytes",
		"staged inputs (manifest or disk.input_bytes)=857358 bytes",
		"file-cache input copies=857358 bytes",
		"uncached shared inputs=1426373243 bytes",
	} {
		if !strings.Contains(reason, part) {
			t.Errorf("missing %q in %q", part, reason)
		}
	}
	// A smaller explicit minimum fits with the same inputs and host reading.
	smaller := *j
	smaller.Spec.Disk = &DiskNeeds{MinScratchBytes: 1_700_000}
	if reason := q.diskHeadroomReason(&smaller, q.s.Machines[m.ID]); reason != "" {
		t.Fatalf("smaller declaration should fit: %s", reason)
	}
}

// After one accepted run the learned scratch peak replaces a smaller hint.
func TestDiskScratchLearnedPeakDrivesAdmission(t *testing.T) {
	q, clock, m, s, out := storageFixture(t)
	m = reportDisk(t, m, clock, "volume", []string{"data"}, 100<<30, 50<<30)
	check(t, q, m, nil)
	s.Disk = &DiskNeeds{ScratchBytes: 1 << 20}
	first := startObservation(t, q, m, s)
	clock.Advance(time.Second)
	if err := q.Complete(storageResult(&first, out, 60<<30)); err != nil {
		t.Fatal(err)
	}
	if p := onlyStorage(t, q); p.Scratch.Samples != 1 {
		t.Fatalf("accepted peak not learned: %+v", p)
	}
	next := submit(t, q, s)
	q.mu.Lock()
	reason := q.diskHeadroomReason(q.s.Jobs[next.ID], q.s.Machines[m.ID])
	targetReason := q.targetFitReason("disk headroom", q.s.Jobs[next.ID], q.s.Machines[m.ID])
	roomy := *q.s.Machines[m.ID]
	q.mu.Unlock()
	if targetReason != reason {
		t.Fatalf("target diagnostics used a different charge: %q versus %q", targetReason, reason)
	}
	if !strings.Contains(reason, "disk: 60.0 GiB needed") || !strings.Contains(reason, "scratch from exact accepted peaks and measured margin=64424509440 bytes") {
		t.Fatalf("learned peak did not drive admission: %q", reason)
	}
	if hint := diskHeadroomReason(&Job{Spec: s}, &roomy); hint != "" {
		t.Fatalf("declared hint alone should fit: %s", hint)
	}
	roomy = reportDisk(t, roomy, clock, "volume", []string{"data"}, 400<<30, 200<<30)
	check(t, q, roomy, nil)
	q.mu.Lock()
	reason = q.diskHeadroomReason(q.s.Jobs[next.ID], q.s.Machines[m.ID])
	q.mu.Unlock()
	if reason != "" {
		t.Fatalf("learned peak refused a host with room: %s", reason)
	}
}

// An environment build a host has not cached charges the environment volume
// with the size another host reported for the same key.
func TestDiskScratchUncachedEnvironmentBuild(t *testing.T) {
	q, c := fixture(t)
	key := strings.Repeat("e", 64)
	builder := machine("builder", "fake", "builder-host")
	builder.EnvironmentBytes = map[string]uint64{key: 40 << 30}
	check(t, q, builder, nil)
	cold := reportDisk(t, machine("cold", "fake", "cold-host"), c, "cold-volume", []string{"environment"}, 100<<30, 30<<30)
	check(t, q, cold, nil)
	j := &Job{Spec: spec("experiment"), EnvironmentRecipes: map[string]EnvironmentRecipe{"fake": {Key: key}}}
	q.mu.Lock()
	defer q.mu.Unlock()
	if reason := q.diskHeadroomReason(j, q.s.Machines[cold.ID]); !strings.Contains(reason, "environment") || !strings.Contains(reason, "disk: 40.0 GiB needed") {
		t.Fatalf("uncached build not charged: %q", reason)
	}
	q.s.Machines[cold.ID].Environments = []string{key}
	if reason := q.diskHeadroomReason(j, q.s.Machines[cold.ID]); reason != "" {
		t.Fatalf("cached environment charged again: %s", reason)
	}
}

func TestDiskScratchOptionalFirstRunAndHighHintRepeat(t *testing.T) {
	q, clock, m, s, out := storageFixture(t)
	const total = 240 << 30
	const volume = "synthetic"
	m = reportDisk(t, m, clock, volume, []string{"data"}, total, 61<<30)
	m.DiskVolumes[0].AllocationUnit = 4096
	m.DiskVolumes[0].PayloadFloorBytes = cacheFreeFloor(total)
	check(t, q, m, nil)
	s.Needs = ResourceNeeds{}
	first := startObservation(t, q, m, s)
	if e := first.StorageEnvelope; e == nil || e.Basis != "exploratory" || e.ScratchChargeBytes == nil || *e.ScratchChargeBytes != 4096 {
		t.Fatalf("cold scratch = %+v", e)
	}
	clock.Advance(time.Second)
	const measured = 2 << 20
	if err := q.Complete(storageResult(&first, out, measured)); err != nil {
		t.Fatal(err)
	}
	s.Disk = &DiskNeeds{ScratchBytes: 90 << 30, InputBytes: 90 << 30}
	repeat := startObservation(t, q, m, s)
	if e := repeat.StorageEnvelope; e == nil || e.Basis != "exact" || e.ScratchChargeBytes == nil || *e.ScratchChargeBytes != measured {
		t.Fatalf("repeat scratch = %+v", e)
	} else if e.InputBytes >= s.Disk.InputBytes {
		t.Fatalf("repeat storage prediction still included the input hint: %+v", e)
	}
	if err := q.Complete(storageResult(&repeat, out, measured)); err != nil {
		t.Fatal(err)
	}

	s.Disk.MinScratchBytes = 25 << 30 // Above the host's available 21 GiB.
	hard := submit(t, q, s)
	if got := check(t, q, m, nil).Job; got != nil {
		t.Fatalf("learned scratch bypassed a hard minimum: %+v", got)
	}
	if held := job(t, q, hard.ID); held.DiagnosticCode != "disk_headroom" || !strings.Contains(held.Reason, "hard disk.min_scratch_bytes") {
		t.Fatalf("hard scratch hold = %s %q", held.DiagnosticCode, held.Reason)
	}
}

func TestResourceMinimumFirstRun(t *testing.T) {
	q, clock := fixture(t)
	small := cpuMachine("small", "small-host", "cpu", 8, 32)
	large := cpuMachine("large", "large-host", "cpu", 8, 96)
	large.CapabilityProfile.SystemMemoryBytes = 128 << 30
	small.HostMemoryBudgetGB, large.HostMemoryBudgetGB = 32, 96
	check(t, q, small, nil)
	check(t, q, large, nil)
	s := cpuSpec(0, 0)
	s.Needs.MinHostMemoryGB = 80
	s.Needs.MinCPUCores = 2
	s.RequirementReasons = map[string]string{"min_host_memory_gb": "The payload builds an 80 GiB index", "min_cpu_cores": "The worker starts two cooperating processes"}
	j := submit(t, q, s)
	if got := check(t, q, small, nil).Job; got != nil {
		t.Fatalf("32 GiB host took an 80 GiB minimum: %+v", got)
	}
	clock.Advance(time.Second)
	got := check(t, q, large, nil).Job
	if got == nil || got.ID != j.ID || got.Memory == nil || got.Memory.launchRAMGB() < 80 || frozenCPUCharge(got) < 2 {
		t.Fatalf("hard minimums not enforced on the matching host: %+v", got)
	}
}

func TestFirstRunResourceHintsPreferAvailableRoom(t *testing.T) {
	q, c := fixture(t)
	small := r5Machine(32)
	large := r5Machine(96)
	small.ID, small.HostID = "a-small", "small-host"
	large.ID, large.HostID = "z-large", "large-host"
	small = reportDisk(t, small, c, "small", []string{"data"}, 240<<30, 61<<30)
	large = reportDisk(t, large, c, "large", []string{"data"}, 240<<30, 150<<30)
	for _, m := range []*Machine{&small, &large} {
		m.DiskVolumes[0].AllocationUnit = 4096
		m.DiskVolumes[0].PayloadFloorBytes = cacheFreeFloor(240 << 30)
	}
	r5Check(t, q, small, r5RAM(32, 32))
	r5Check(t, q, large, r5RAM(96, 96))
	s := cpuSpec(1, 80)
	s.Disk = &DiskNeeds{ScratchBytes: 90 << 30}
	j := submit(t, q, s)
	if got := assignedJob(r5Check(t, q, small, r5RAM(32, 32))); got != nil {
		t.Fatal("smaller host took a job while a host had room for both hints")
	}
	got := r5Start(t, q, r5Check(t, q, large, r5RAM(96, 96)), j.ID)
	if got.StorageEnvelope == nil || *got.StorageEnvelope.ScratchChargeBytes != 4096 {
		t.Fatalf("preferred worker reserved the hint: %+v", got.StorageEnvelope)
	}
}
