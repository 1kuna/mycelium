package planrecord

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/pour"
)

func fixture(jobs int) contract.Snapshot {
	now := time.Date(2026, 1, 2, 3, 4, 5, 123456789, time.UTC)
	target := contract.ExecutionTarget{OS: "linux", Arch: "amd64", Platform: "cpu"}
	var s contract.Snapshot
	s.Now, s.StoreHost = now, "first"
	for _, id := range []string{"first", "second"} {
		s.Machines = append(s.Machines, contract.MachineView{ID: id, Fresh: true, Lending: true, SetupPermits: 2,
			Inventory: contract.Inventory{Kind: contract.MachineKind{OS: target.OS, Arch: target.Arch, Platforms: []string{"cpu"}}, LogicalCPUs: 8, RAMBytes: 32 << 30},
			Sample:    contract.Sample{At: now, FreeCPUs: 8, Pools: []contract.Pool{{Name: "ram", CapacityBytes: 32 << 30, FreeBytes: 32 << 30}}}})
	}
	for i := range jobs {
		id := fmt.Sprintf("job-%04d", i)
		j := contract.JobView{ID: id, Project: "trial", Class: "experiment", State: contract.StateQueued, Ready: true, Queued: now,
			Work: contract.WorkKey(id), Variants: []contract.Variant{{Target: target, CPUCores: 2, FirstRunHost: 4 << 30}},
			Estimates: map[contract.RouteKey]contract.Estimate{
				{Machine: "first"}:  {Duration: time.Minute, Cores: 2, PeakHost: 4 << 30, Success: 1},
				{Machine: "second"}: {Duration: 10 * time.Second, Cores: 2, PeakHost: 4 << 30, Success: 1},
			}}
		if i == 1 {
			j.Allowed = []string{} // empty denies every machine
		}
		s.Jobs = append(s.Jobs, j)
	}
	return s
}

func privateDir(t *testing.T) string {
	t.Helper()
	dir := filepath.Join(t.TempDir(), "capture")
	if err := os.Mkdir(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	return dir
}

func TestPlanRecordingReplaysLearnedPricesAndDenyAll(t *testing.T) {
	dir := privateDir(t)
	r, err := Open(dir, "test-release")
	if err != nil {
		t.Fatal(err)
	}
	snap := fixture(500)
	want := pour.New().Plan(snap)
	if !slices.ContainsFunc(want.Starts, func(st contract.Start) bool {
		return st.Job == snap.Jobs[0].ID && st.Machine == "second"
	}) || slices.ContainsFunc(want.Starts, func(st contract.Start) bool { return st.Job == snap.Jobs[1].ID }) {
		t.Fatal("fixture did not exercise both learned prices and the empty allow-list")
	}
	r.Offer(snap, want)
	r.Close()

	entries, err := os.ReadDir(dir)
	if err != nil || len(entries) != 1 {
		t.Fatalf("got %d recording segments: %v", len(entries), err)
	}
	info, err := entries[0].Info()
	if err != nil || info.Mode().Perm() != 0o600 {
		t.Fatalf("capture permissions: %v, %v", info, err)
	}
	t.Logf("%d jobs and %d eligible machines, compressed frame %d bytes", len(snap.Jobs), len(snap.Machines), info.Size())
	file, err := os.Open(filepath.Join(dir, info.Name()))
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	decode, stream, err := Read(file)
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Close()
	var frame Frame
	if err := decode.Decode(&frame); err != nil {
		t.Fatal(err)
	}
	if frame.Release != "test-release" || frame.Input.StoreHost != snap.StoreHost || !frame.Input.Now.Equal(snap.Now) || frame.Input.Jobs[1].Allowed == nil {
		t.Fatal("recorded frame lost planner inputs")
	}
	if got := pour.New().Plan(frame.Input); !SameActions(got, want) {
		t.Fatalf("replayed plan changed: %d starts versus %d, %d reasons versus %d", len(got.Starts), len(want.Starts), len(got.Reasons), len(want.Reasons))
	}
	if !SameActions(frame.Plan, want) {
		t.Fatal("recording changed the committed plan")
	}
	if err := decode.Decode(new(Frame)); !errors.Is(err, io.EOF) {
		t.Fatalf("recording did not end cleanly: %v", err)
	}
}

func TestPlanRecordingCapsIncludePriorSegments(t *testing.T) {
	dir := privateDir(t)
	root, lock, err := openLocal(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	defer lock.Close()
	if second, secondLock, err := openLocal(dir); err == nil {
		_ = secondLock.Close()
		_ = second.Close()
		t.Fatal("two writers opened the same recording directory")
	}
	s := fixture(2)
	frame := Frame{Release: "fixture", Input: s, Plan: pour.New().Plan(s)}
	w := &writer{root: root, days: map[string]int64{}, dayLimit: dayLimit, totalLimit: totalLimit}
	at := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	size, err := w.write(at, frame)
	if err != nil || size == 0 {
		t.Fatalf("initial frame: %d bytes, %v", size, err)
	}
	if err := w.file.Close(); err != nil {
		t.Fatal(err)
	}
	// Simulate a restarted writer with a tiny daily budget and a total
	// budget that can fit one more frame, but only on a later day.
	restarted := &writer{root: root, projector: w.projector, days: map[string]int64{}, dayLimit: int64(size), totalLimit: 2 * int64(size)}
	if err := restarted.measure(lock); err != nil {
		t.Fatal(err)
	}
	if n, err := restarted.write(at.Add(time.Minute), frame); err != nil || n != 0 {
		t.Fatalf("restart reopened today's budget: %d bytes, %v", n, err)
	}
	if n, err := restarted.write(at.AddDate(0, 0, 1), frame); err != nil || n != size {
		t.Fatalf("next day wrote %d bytes, want %d: %v", n, size, err)
	}
	defer restarted.file.Close()
	if n, err := restarted.write(at.AddDate(0, 0, 2), frame); err != nil || n != 0 {
		t.Fatalf("total budget reopened: %d bytes, %v", n, err)
	}
}

func TestPlanRecordingSamplesQuietPassesAndDropsWhenBusy(t *testing.T) {
	dir := privateDir(t)
	r, err := Open(dir, "test-release")
	if err != nil {
		t.Fatal(err)
	}
	s := fixture(2)
	r.Offer(s, contract.Plan{})
	s.Now = s.Now.Add(time.Second)
	r.Offer(s, contract.Plan{})
	r.Close()
	if r.seen != 2 || r.skipped != 1 || r.written != 1 {
		t.Fatalf("quiet sample counts: %d, %d, %d", r.seen, r.skipped, r.written)
	}
	// Hold the writer still while offering two passes with a start.
	r = &Recorder{queue: make(chan pairing, 1)}
	plan := pour.New().Plan(s)
	if len(plan.Starts) == 0 {
		t.Fatal("fixture did not start a job")
	}
	r.Offer(s, plan)
	r.Offer(s, plan)
	<-r.queue
	r.Offer(s, plan)
	next := <-r.queue
	if next.seen != 3 || next.skipped != 0 {
		t.Fatalf("start passes did not bypass sampling: %+v", next)
	}
}

func TestPlanRecordingClosesDuringOffers(t *testing.T) {
	r, err := Open(privateDir(t), "test-release")
	if err != nil {
		t.Fatal(err)
	}
	started, done := make(chan struct{}), make(chan struct{})
	s := fixture(2)
	plan := pour.New().Plan(s)
	go func() {
		defer close(done)
		r.Offer(s, plan)
		close(started)
		for range 100 {
			r.Offer(s, plan)
		}
	}()
	<-started
	r.Close()
	<-done
	if r.written == 0 {
		t.Fatal("close did not drain the recorder")
	}
}
