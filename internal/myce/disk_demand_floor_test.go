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

// Exercise the committed demand route and the real sweep between two check-ins.
func TestSweepReclaimsWhatPlacementRequires(t *testing.T) {
	const MiB = 1 << 20
	for _, tc := range []struct {
		name                                  string
		machine                               Machine
		total, free, need, foreign, evictable uint64
		entries                               int
		cpu                                   bool
	}{
		{"accelerator stage", machine("worker", "xpu"), demandVolumeTotal, shortVolumeFree(), demandJobNeed, 0, 1 << 30, 3, false},
		{"CPU on two-card worker", m3Machine(), demandVolumeTotal, shortVolumeFree(), demandJobNeed, 0, 1 << 30, 3, true},
		{"demand fits without padding", machine("worker", "xpu"), 4096 * MiB, 3840 * MiB, 3008 * MiB, 128 * MiB, 192 * MiB, 1, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			q, clock := fixture(t)
			s := demandStage()
			s.Disk.MinScratchBytes = tc.need
			if tc.cpu {
				s.Needs = ResourceNeeds{Platform: Platform{Required: []string{"cpu"}}, HostMemoryGB: 1}
			}
			j := submit(t, q, s)
			m := tc.machine
			floor := cacheFreeFloor(tc.total)
			updateDisk := func(free uint64) {
				m.DiskVolumes = []DiskVolume{{ID: "data-volume", Roots: []string{"data"}, TotalBytes: tc.total,
					FreeBytes: free, PayloadFloorBytes: floor, SampledAt: clock.Now()}}
			}
			offer := func() *Job {
				if m.Devices != nil {
					return assignedJob(machineCheck(t, q, m))
				}
				return check(t, q, m, nil).Job
			}
			updateDisk(tc.free)
			if got := offer(); got != nil {
				t.Fatalf("placement admitted a stage short of the payload floor: %s", got.ID)
			}
			held := q.jobHold(q.s.Jobs[j.ID])
			if held == nil || held.code != "disk_headroom" || !strings.Contains(held.Detail, "floor="+strconv.FormatUint(floor, 10)) {
				t.Fatalf("stage hold = %+v, want disk_headroom against the payload floor", held)
			}
			demand := q.workerDiskDemand(t.Context(), workerDiskDemandRequest{Machine: m.ID, Session: m.Session})
			if len(demand) != 1 || demand[0].Bytes != tc.need {
				t.Fatalf("worker demand = %+v, want %d bytes", demand, tc.need)
			}

			server := httptest.NewServer(API{Queue: q, Token: "fixture-token"}.Handler())
			defer server.Close()
			var free atomic.Uint64
			free.Store(tc.free)
			dir := t.TempDir()
			b := newWorkerDiskBudget(clock, func(string) (DiskReading, error) {
				return DiskReading{Volume: "fixture", TotalBytes: tc.total, FreeBytes: free.Load(), BlockBytes: 4096}, nil
			})
			b.inventoryDir = dir
			b.foreign = map[string]foreignDiskUse{"fixture": {peakGrowth: tc.foreign}}
			b.add(diskBudgetRoot{name: "data", path: dir})
			evicted := 0
			b.add(diskBudgetRoot{name: "files", path: dir, candidates: func(context.Context) (diskBudgetCandidateSet, error) {
				var set diskBudgetCandidateSet
				for i := evicted; i < tc.entries; i++ {
					set.entries = append(set.entries, diskBudgetCandidate{path: "blob-" + strconv.Itoa(i), used: clock.Now().Add(-time.Hour), bytes: tc.evictable,
						evict: func(context.Context, diskCacheEviction) (bool, error) {
							evicted++
							free.Add(tc.evictable)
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
				t.Fatalf("sweep evicted %d entries of %d bytes, want one", evicted, tc.evictable)
			}

			clock.Advance(time.Second)
			updateDisk(free.Load())
			if got := offer(); got == nil || got.ID != j.ID {
				t.Fatalf("stage did not start after the sweep freed its headroom: %+v", got)
			}
		})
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
	m.DiskVolumes = []DiskVolume{demandVolume(shortVolumeFree(), clock.Now())}
	m.DiskVolumes[0].AllocationUnit = 4096
	s := Spec{Name: "stage", Project: "test", Priority: "experiment", Kind: "sample", Needs: e.Variants[0].Needs}
	parent := &Job{ID: "stage", State: "queued", Spec: s, Extensions: []Extension{e}, Queued: clock.Now(), WaitingSince: clock.Now(), FanOut: &FanOutProgress{}}
	parent.Spec.FanOut = &FanOut{Pieces: []FanOutPiece{{Key: "a", Args: []string{"piece-a"}}, {Key: "b"}}}
	parent.Completion = &CompletionState{WebhookTarget: "orch"}
	// Seed the accepted observation for the executed piece's arguments.
	piece := extensionJobs(parent, &m, true)[0]
	piece.Spec.Args = []string{"piece-a"}
	key := q.storageKey(piece, &m)
	if key == nil {
		t.Fatal("no storage key for the qualified piece")
	}
	if err := q.update(func() error {
		q.putJob(parent.ID, parent)
		id := identityHash(key)
		q.touchCatalog("storage_observations/" + id)
		charge := StorageRange{Samples: 1, Min: demandJobNeed, Peak: demandJobNeed}
		q.s.StorageObservations = map[string]StorageObservation{id: {Key: *key, Family: storageFamily(s.Project, *key),
			Scratch: charge, Managed: charge, AllocationUnit: 4096, RecordedAt: clock.Now()}}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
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
	if demand := q.workerDiskDemand(t.Context(), workerDiskDemandRequest{Machine: m.ID, Session: m.Session}); len(demand) != 1 || demand[0].Bytes != demandJobNeed {
		t.Errorf("queue disk demand for the held parent = %+v, want %d bytes", demand, demandJobNeed)
	}

	// The idle sweep target is already met. Only the piece's disk demand
	// should cause the sweep to reclaim this entry.
	dir := t.TempDir()
	free := shortVolumeFree()
	b := newWorkerDiskBudget(clock, func(string) (DiskReading, error) {
		return DiskReading{Volume: "fixture", TotalBytes: demandVolumeTotal, FreeBytes: free, BlockBytes: 4096}, nil
	})
	b.inventoryDir = dir
	b.add(diskBudgetRoot{name: "data", path: dir})
	b.add(diskBudgetRoot{name: "files", path: dir, candidates: func(context.Context) (diskBudgetCandidateSet, error) {
		return diskBudgetCandidateSet{entries: []diskBudgetCandidate{{path: "blob", bytes: 1 << 30,
			evict: func(context.Context, diskCacheEviction) (bool, error) {
				free += 1 << 30
				return true, nil
			}}}}, nil
	}})
	sweep := &workerDiskSweep{w: Worker{Machine: m, Clock: clock, Client: Client{URL: server.URL, Token: "fixture-token"}, diskBudget: b},
		report: WorkerHygieneCollection{NextAt: clock.Now().Add(time.Hour)}}
	if err := sweep.run(t.Context(), dir, clock.Now()); err != nil {
		t.Fatal(err)
	}
	if free != shortVolumeFree()+1<<30 {
		t.Fatalf("sweep left %d free bytes, want one 1 GiB entry reclaimed for the piece", free)
	}
	clock.Advance(time.Second)
	m.DiskVolumes[0].FreeBytes = free
	m.DiskVolumes[0].SampledAt = clock.Now()
	child := check(t, q, m, nil).Job
	if child == nil || child.Batch == nil || child.Batch.Parent != parent.ID || strings.Join(child.Spec.Args, " ") != "piece-a" {
		t.Fatalf("the sweep did not unblock the next piece: %+v", child)
	}
	q.mu.RLock()
	binding := q.s.Jobs[child.ID].Completion
	q.mu.RUnlock()
	if binding != nil {
		t.Fatal("piece created at assignment inherited the parent receiver")
	}
}
