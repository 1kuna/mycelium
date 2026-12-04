package myce

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// A data volume 0.5 GiB short of the payload floor plus the job's need, yet
// far above the 1% filesystem floor: the production incident in #2655.
const (
	demandVolumeTotal = uint64(1 << 40)
	demandJobNeed     = uint64(6 << 30)
)

func demandVolume(free uint64, at time.Time) DiskVolume {
	return DiskVolume{ID: "data-volume", Roots: []string{"data"}, TotalBytes: demandVolumeTotal, FreeBytes: free,
		PayloadFloorBytes: cacheFreeFloor(demandVolumeTotal), SampledAt: at}
}

// A production stage on an accelerator, as in the incident.
func demandStage() Spec {
	s := spec("production")
	s.Needs.Platform = Platform{Required: []string{"xpu"}}
	s.Disk = &DiskNeeds{MinScratchBytes: demandJobNeed}
	return s
}

func shortVolumeFree() uint64 {
	return cacheFreeFloor(demandVolumeTotal) + demandJobNeed - 512<<20
}

// The sweep frees what placement requires, and the stage starts without an
// operator. Before #2655 the queue judged shortage against the 1% floor,
// reported no demand, the sweep reclaimed nothing and the stage stranded.
func TestSweepReclaimsWhatPlacementRequires(t *testing.T) {
	q, clock := fixture(t)
	j := submit(t, q, demandStage())
	m := machine("worker", "xpu")
	m.DiskVolumes = []DiskVolume{demandVolume(shortVolumeFree(), clock.Now())}
	if got := check(t, q, m, nil).Job; got != nil {
		t.Fatalf("placement admitted a stage short of the payload floor: %s", got.ID)
	}
	held := q.jobHold(q.s.Jobs[j.ID])
	if held == nil || held.code != "disk_headroom" || !strings.Contains(held.Detail, "floor="+strconv.FormatUint(cacheFreeFloor(demandVolumeTotal), 10)) {
		t.Fatalf("stage hold = %+v, want disk_headroom against the payload floor", held)
	}

	server := httptest.NewServer(API{Queue: q, Token: "fixture-token"}.Handler())
	defer server.Close()
	var free atomic.Uint64
	free.Store(shortVolumeFree())
	dir := t.TempDir()
	b := newWorkerDiskBudget(clock, func(string) (DiskReading, error) {
		return DiskReading{Volume: "fixture", TotalBytes: demandVolumeTotal, FreeBytes: free.Load(), BlockBytes: 4096}, nil
	})
	b.inventoryDir = dir
	b.add(diskBudgetRoot{name: "data", path: dir})
	evicted := 0
	b.add(diskBudgetRoot{name: "files", path: dir, candidates: func(context.Context) (diskBudgetCandidateSet, error) {
		var set diskBudgetCandidateSet
		for i := evicted; i < 3; i++ {
			set.entries = append(set.entries, diskBudgetCandidate{path: "blob-" + strconv.Itoa(i), used: clock.Now().Add(-time.Hour), bytes: 1 << 30,
				evict: func(context.Context, diskCacheEviction) (bool, error) {
					evicted++
					free.Add(1 << 30)
					return true, nil
				}})
		}
		return set, nil
	}})
	sweep := &workerDiskSweep{w: Worker{Machine: m, Clock: clock, Client: Client{URL: server.URL, Token: "fixture-token"}, diskBudget: b},
		report: WorkerHygieneCollection{NextAt: clock.Now().Add(time.Hour)}}
	if err := sweep.run(t.Context(), dir, clock.Now()); err != nil {
		t.Fatal(err)
	}
	if evicted != 1 {
		t.Fatalf("sweep evicted %d reclaimable GiB, want the one covering the 0.5 GiB shortfall", evicted)
	}

	clock.Advance(time.Second)
	m.DiskVolumes = []DiskVolume{demandVolume(free.Load(), clock.Now())}
	if got := check(t, q, m, nil).Job; got == nil || got.ID != j.ID {
		t.Fatalf("stage did not start after the sweep freed its headroom: %+v", got)
	}
}

// A fan-out parent names its pieces' disk hold with numbers, as a single job
// does, instead of "can't run anywhere" (#2655).
func TestFanOutParentShowsDiskHeadroom(t *testing.T) {
	q, clock := fixture(t)
	e := fakeExtension(t)
	e.Variants = []ExtensionVariant{{
		Target:    ExecutionTarget{OS: runtime.GOOS, Arch: runtime.GOARCH, Platform: "fake"},
		Needs:     ResourceNeeds{Platform: Platform{Required: []string{"fake"}}, MemoryGB: e.MemoryGB, HostMemoryGB: e.HostMemoryGB},
		Execution: ExecutionSpec{Main: ExecutionMember{Command: e.Run}},
		Check:     e.Check,
		Baselines: e.Baselines,
	}}
	m := placementMachine("worker", "unified", 16, 16, e)
	s := Spec{Name: "stage", Project: "test", Priority: "experiment", Kind: "sample", Needs: e.Variants[0].Needs, Disk: &DiskNeeds{MinScratchBytes: demandJobNeed}}
	parent := &Job{ID: "stage", State: "queued", Spec: s, Extensions: []Extension{e}, Queued: clock.Now(), WaitingSince: clock.Now(), FanOut: &FanOutProgress{}}
	parent.Spec.FanOut = &FanOut{Pieces: []FanOutPiece{{Key: "a"}, {Key: "b"}}}
	parent.Completion = &CompletionState{WebhookTarget: "orch"}
	if err := q.update(func() error { q.putJob(parent.ID, parent); return nil }); err != nil {
		t.Fatal(err)
	}
	m.DiskVolumes = []DiskVolume{demandVolume(shortVolumeFree(), clock.Now())}
	if got := check(t, q, m, nil).Job; got != nil {
		t.Fatalf("placement admitted a piece short of the payload floor: %s", got.ID)
	}

	server := httptest.NewServer(API{Queue: q, Token: "fixture-token"}.Handler())
	defer server.Close()
	req, _ := http.NewRequest(http.MethodGet, server.URL+"/api/jobs/"+parent.ID, nil)
	req.Header.Set("Authorization", "Bearer fixture-token")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var status struct {
		DiagnosticCode     string               `json:"diagnostic_code"`
		Hold               *Hold                `json:"hold"`
		VariantEligibility []VariantEligibility `json:"variant_eligibility"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&status); err != nil {
		t.Fatal(err)
	}
	floor := cacheFreeFloor(demandVolumeTotal)
	if status.DiagnosticCode != "disk_headroom" || status.Hold == nil {
		t.Fatalf("fan-out parent status = %+v, want disk_headroom", status)
	}
	if len(status.VariantEligibility) != 1 || !status.VariantEligibility[0].Qualified || status.VariantEligibility[0].Eligible {
		t.Fatalf("variant eligibility = %+v, want one qualified variant held for disk", status.VariantEligibility)
	}
	variantReason := strings.Join(status.VariantEligibility[0].Reasons, " ")
	for _, want := range []string{
		"disk_headroom",
		"free=" + strconv.FormatUint(shortVolumeFree(), 10),
		"floor=" + strconv.FormatUint(floor, 10),
		"need=" + strconv.FormatUint(demandJobNeed, 10),
	} {
		if !strings.Contains(status.Hold.Detail, want) {
			t.Errorf("hold detail %q lacks %s", status.Hold.Detail, want)
		}
		if !strings.Contains(variantReason, want) {
			t.Errorf("variant reason %q lacks %s", variantReason, want)
		}
	}
	if demand := q.pendingDiskDemand(q.s.Machines[m.ID]); len(demand) != 1 || demand[0].Bytes != demandJobNeed {
		t.Errorf("queue disk demand for the held parent = %+v, want %d bytes", demand, demandJobNeed)
	}

	// Naming the hold changes no placement: a host with room still takes the
	// next piece, as before #2655.
	roomy := placementMachine("roomy", "unified", 16, 16, e)
	roomy.DiskVolumes = []DiskVolume{demandVolume(4*demandJobNeed+cacheFreeFloor(demandVolumeTotal), clock.Now())}
	child := check(t, q, roomy, nil).Job
	if child == nil || child.Batch == nil || child.Batch.Parent != parent.ID {
		t.Fatalf("a host with room did not take the next piece: %+v", child)
	}
	q.mu.RLock()
	binding := q.s.Jobs[child.ID].Completion
	q.mu.RUnlock()
	if binding != nil {
		t.Fatal("piece created at assignment inherited the parent receiver")
	}
}
