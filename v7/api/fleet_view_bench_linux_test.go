package api

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/core"
	"mycelium/v7/pour"
	"mycelium/v7/store"
)

// Run with -benchtime=30x for a 30-second concurrent sample. Process CPU is
// reported as CPU seconds per elapsed minute, including system time.
func BenchmarkFleetView(b *testing.B) {
	b.Run("after_plan", func(b *testing.B) {
		q := benchmarkFleet(b)
		for b.Loop() {
			b.StopTimer()
			if err := q.Tick(b.Context()); err != nil {
				b.Fatal(err)
			}
			b.StartTimer()
			if _, err := q.View(b.Context()); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("with_hook_and_two_status_readers", func(b *testing.B) {
		q := benchmarkFleet(b)
		ctx, cancel := context.WithCancel(b.Context())
		delivered := make(chan error, 1)
		go func() { delivered <- Deliver(ctx, q, "/bin/true", nil, contract.SystemClock{}) }()
		defer func() {
			cancel()
			if err := <-delivered; err != nil {
				b.Error(err)
			}
		}()
		handler := Handler(q, fakeBlobs{}, Options{Token: "fixture-token"})
		var readers sync.WaitGroup
		readCtx, stopReaders := context.WithCancel(ctx)
		defer func() { stopReaders(); readers.Wait() }()
		var replies atomic.Int64
		for range 2 {
			readers.Go(func() {
				ticker := time.NewTicker(time.Second)
				defer ticker.Stop()
				for {
					select {
					case <-readCtx.Done():
						return
					case <-ticker.C:
						req := httptest.NewRequestWithContext(readCtx, http.MethodGet, "/api/status", nil)
						req.Header.Set("Authorization", "Bearer fixture-token")
						w := httptest.NewRecorder()
						handler.ServeHTTP(w, req)
						if readCtx.Err() == nil {
							if w.Code != http.StatusOK {
								b.Errorf("status %d", w.Code)
							}
							replies.Add(1)
						}
					}
				}
			})
		}
		ticker := time.NewTicker(time.Second)
		defer ticker.Stop()
		cpu, started := processCPU(b), time.Now()
		for b.Loop() {
			<-ticker.C
			if err := q.Tick(ctx); err != nil {
				b.Fatal(err)
			}
			// Commit a receiver change to wake the health hook even if
			// the next plan has no durable changes. No job uses it.
			if err := q.SetReceiver(ctx, "example", "unused", contract.Receiver{URL: "https://example.invalid"}); err != nil {
				b.Fatal(err)
			}
		}
		elapsed := time.Since(started).Seconds()
		b.ReportMetric((processCPU(b)-cpu)*60/elapsed, "cpu-s/min")
		b.ReportMetric(float64(b.N)/elapsed, "plans/s")
		b.ReportMetric(float64(replies.Load())/elapsed, "status/s")
	})
}

func processCPU(tb testing.TB) float64 {
	tb.Helper()
	var usage syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &usage); err != nil {
		tb.Fatal(err)
	}
	return float64(usage.Utime.Nano()+usage.Stime.Nano()) / float64(time.Second)
}

func benchmarkFleet(tb testing.TB) *core.Queue {
	tb.Helper()
	dbPath := filepath.Join(tb.TempDir(), "queue.db")
	clock := contract.NewFakeClock(t0)
	db, err := store.Open(dbPath, clock)
	if err != nil {
		tb.Fatal(err)
	}
	_, err = db.Write(func(tx *store.Tx) error {
		for i := range 450 {
			job := statusPageJob(i)
			job.Spec.Name = fmt.Sprintf("entry-%02d", i%64)
			job.Spec.Run.Command = []string{job.Spec.Name}
			if err := tx.PutJob(&store.Job{ID: job.ID, Spec: job.Spec, Queued: job.Queued, WaitingSince: job.Queued, State: job.State, Revision: 1}); err != nil {
				return err
			}
		}
		finished := t0.Add(-time.Hour)
		for i := range 45000 {
			id := fmt.Sprintf("retained-%05d", i)
			j := &store.Job{ID: id, Spec: contract.Spec{Name: "finished", Project: "example"},
				State: contract.StateSucceeded, Revision: 2, Attempt: 1, Queued: finished.Add(-time.Minute), FinishedAt: &finished}
			if err := tx.PutJob(j); err != nil {
				return err
			}
		}
		return nil
	})
	if closeErr := db.Close(); closeErr != nil || err != nil {
		tb.Fatalf("seed queue: %v, close: %v", err, closeErr)
	}
	q, err := core.Open(core.Config{
		DB: dbPath, Clock: clock, Planner: pour.New(),
		Variants: func(contract.Spec, *contract.Extension) ([]contract.Variant, error) {
			return []contract.Variant{{Target: contract.ExecutionTarget{OS: "darwin", Arch: "arm64", Platform: "cpu"}}}, nil
		},
		Register: func(e contract.Extension) (contract.Extension, error) { return e, nil },
	})
	if err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(func() { _ = q.Close() })
	cached := make([]string, 2048)
	for i := range cached {
		cached[i] = fmt.Sprintf("files/%064x", i)
	}
	for i, kind := range []contract.MachineKind{
		{OS: "linux", Arch: "amd64", Platforms: []string{"cpu"}},
		{OS: "linux", Arch: "arm64", Platforms: []string{"cpu"}},
		{OS: "windows", Arch: "amd64", Platforms: []string{"cpu"}},
		{OS: "darwin", Arch: "amd64", Platforms: []string{"cpu"}},
		{OS: "linux", Arch: "amd64", Platforms: []string{"cuda"}},
	} {
		inventory := &contract.Inventory{Kind: kind, LogicalCPUs: 8, RAMBytes: 32 << 30, Fingerprint: fmt.Sprint(i)}
		sample := contract.Sample{At: clock.Now(), FreeCPUs: 8, Pools: []contract.Pool{{Name: "ram", FreeBytes: 30 << 30, CapacityBytes: 32 << 30}}}
		if i == 4 {
			inventory.Devices = []contract.Device{{ID: "cuda:0", Platform: "cuda", MemoryBytes: 24 << 30}}
			sample.Pools = append(sample.Pools, contract.Pool{Name: "cuda:0", CapacityBytes: 24 << 30, FreeBytes: 24 << 30})
		}
		if _, err := q.Checkin(tb.Context(), contract.Checkin{Machine: fmt.Sprintf("worker-%d", i), Session: "session", Inventory: inventory, Sample: sample, Cached: cached}); err != nil {
			tb.Fatal(err)
		}
	}
	// Prime retained summaries, as on a queue serving repeated status reads.
	if v, err := q.View(tb.Context()); err != nil || v.Retained != 45000 {
		tb.Fatalf("prime retained view: %d finished, %v", v.Retained, err)
	}
	return q
}

// TestFleetViewJSON prints a comparable digest after removing only the
// priced comparison lines and their use as the headline's next action.
func TestFleetViewJSON(t *testing.T) {
	q := benchmarkFleet(t)
	if err := q.Tick(t.Context()); err != nil {
		t.Fatal(err)
	}
	v, err := q.View(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	var priced int
	for i := range v.Jobs {
		j := &v.Jobs[i]
		var advice []string
		for _, line := range j.VariantAdvice {
			if strings.Contains(line, "could move the fleet from") {
				priced++
			} else {
				advice = append(advice, line)
			}
		}
		j.VariantAdvice = advice
	}
	slices.SortFunc(v.Jobs, func(a, b contract.Job) int { return strings.Compare(a.ID, b.ID) })
	doc := Status(v, nil)
	if doc.Counts["waiting"] != 450 || len(doc.Machines) != 5 {
		t.Fatalf("fixture has %d waiting jobs and %d machines", doc.Counts["waiting"], len(doc.Machines))
	}
	// Machine rows come from a map keyed by stable identity.
	slices.SortFunc(doc.Machines, func(a, b contract.CompactMachine) int { return strings.Compare(a.ID, b.ID) })
	data, err := json.Marshal(doc)
	if err != nil {
		t.Fatal(err)
	}
	j, err := q.Job(t.Context(), v.Jobs[0].ID)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.ContainsFunc(j.VariantAdvice, func(s string) bool { return strings.Contains(s, "could move the fleet from") }) {
		t.Fatalf("expected a priced comparison on the job: %v", j.VariantAdvice)
	}
	t.Logf("priced comparisons: %d; status JSON without comparison text: %x", priced, sha256.Sum256(data))
	if priced != 0 {
		t.Errorf("fleet view included %d priced comparisons", priced)
	}
}
