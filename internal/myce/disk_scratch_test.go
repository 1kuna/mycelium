package myce

import (
	"strings"
	"testing"
	"time"
)

func TestDiskHeadroomAttributesLargeDeclaredScratch(t *testing.T) {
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
	reason := q.diskHeadroomReason(j, q.s.Machines[m.ID])
	for _, part := range []string{
		"91.3 GiB needed, 61.2 GiB free",
		"floor=9946101555 bytes need=98064852119 bytes",
		"declared disk.scratch_bytes=96636764160 bytes",
		"staged inputs (manifest or disk.input_bytes)=857358 bytes",
		"file-cache input copies=857358 bytes",
		"uncached shared inputs=1426373243 bytes",
	} {
		if !strings.Contains(reason, part) {
			t.Errorf("missing %q in %q", part, reason)
		}
	}
	// A separately authored, smaller estimate fits with the same inputs and
	// host reading. The scheduler honors the estimate supplied by each job.
	smaller := *j
	smaller.Spec.Disk = &DiskNeeds{ScratchBytes: 1_700_000}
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
	roomy := *q.s.Machines[m.ID]
	q.mu.Unlock()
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
