package dev

import (
	"bytes"
	"compress/gzip"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"

	"mycelium/v7/api"
	"mycelium/v7/contract"
	"mycelium/v7/planrecord"
	"mycelium/v7/pour"
)

func TestPlanRecordingLeavesQueueGrantsUnchanged(t *testing.T) {
	now := time.Date(2026, 1, 2, 10, 20, 30, 0, time.UTC)
	root := t.TempDir()
	dir := filepath.Join(root, "recording")
	if err := os.Mkdir(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	run := func(db, capture string) contract.Job {
		t.Helper()
		clock := contract.NewFakeClock(now)
		n, err := NewQueue(QueueConfig{DB: db, Clock: clock, PlanRecordingDir: capture, API: api.Options{Release: "test-release"}})
		if err != nil {
			t.Fatal(err)
		}
		defer func() {
			if err := n.Close(); err != nil {
				t.Error(err)
			}
		}()
		const gb = 1 << 30
		job, err := n.Queue.Submit(t.Context(), contract.SubmitRequest{Spec: contract.Spec{
			Name: "job", Project: "test", SubmissionKey: "test", Run: contract.RunSpec{Command: []string{"true"}},
			Needs: contract.ResourceNeeds{CPUCores: 1, MemoryGB: 1},
		}})
		if err != nil {
			t.Fatal(err)
		}
		inv := contract.Inventory{Kind: contract.MachineKind{OS: "linux", Arch: "amd64", Platforms: []string{"cpu"}}, LogicalCPUs: 8, RAMBytes: 32 * gb}
		for i := range 12 {
			clock.Advance(time.Second)
			_, err := n.Queue.Checkin(t.Context(), contract.Checkin{
				Machine: "worker", Session: "session", Ledger: "ledger", LedgerComplete: true,
				Inventory: &inv, Sample: contract.Sample{At: clock.Now(), Sequence: uint64(i + 1), FreeCPUs: 8,
					Pools: []contract.Pool{{Name: "ram", CapacityBytes: 32 * gb, FreeBytes: 32 * gb}},
				},
			})
			if err != nil {
				t.Fatal(err)
			}
			if err := n.Queue.Tick(t.Context()); err != nil {
				t.Fatal(err)
			}
		}
		got, err := n.Queue.Job(t.Context(), job.ID)
		if err != nil {
			t.Fatal(err)
		}
		return got
	}

	off := run(filepath.Join(root, "off", "queue.db"), "")
	on := run(filepath.Join(root, "on", "queue.db"), dir)
	if off.Machine != "worker" || on.Machine != off.Machine || on.Attempt != off.Attempt || on.State != off.State {
		t.Fatalf("recording affected grant: off=%s/%s/%d on=%s/%s/%d", off.Machine, off.State, off.Attempt, on.Machine, on.State, on.Attempt)
	}
	segments, err := filepath.Glob(filepath.Join(dir, "*.mpk.gz"))
	if err != nil || len(segments) != 1 {
		t.Fatalf("got %d recording segments: %v", len(segments), err)
	}
	file, err := os.Open(segments[0])
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil {
		t.Fatal(err)
	}
	decode, stream, err := planrecord.Read(file)
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Close()
	var passes, starts int
	for {
		var frame planrecord.Frame
		if err := decode.Decode(&frame); errors.Is(err, io.EOF) {
			break
		} else if err != nil {
			t.Fatal(err)
		}
		replay := pour.New().Plan(frame.Input)
		if !planrecord.SameActions(replay, frame.Plan) {
			t.Fatalf("replayed pass %d changed starts or stops", passes)
		}
		starts += len(frame.Plan.Starts)
		passes++
	}
	t.Logf("%d committed queue passes, %d starts, %d compressed bytes", passes, starts, info.Size())
	if starts == 0 {
		t.Fatal("recording missed the grant")
	}
}

func TestPlanRecordingMasksAuthoredSelectors(t *testing.T) {
	const (
		marker   = "private_fixture_"
		host     = marker + "registered"
		project  = marker + "project"
		selector = "https://example.invalid/" + marker + "unregistered"
	)
	dir := filepath.Join(t.TempDir(), "recording")
	if err := os.Mkdir(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	clock := contract.NewFakeClock(time.Date(2026, 1, 2, 10, 20, 30, 0, time.UTC))
	n, err := NewQueue(QueueConfig{
		DB: filepath.Join(t.TempDir(), "queue.db"), Clock: clock, PlanRecordingDir: dir,
		API: api.Options{Release: marker + "release"},
	})
	if err != nil {
		t.Fatal(err)
	}
	closeNode := sync.OnceValue(n.Close)
	defer func() { _ = closeNode() }()

	policy := fmt.Sprintf(`version: 1
projects:
  %q:
    allowed_machines: [%q, %q]
    stored_on: [%q]
    classes: {experiment: {allowed_machines: [%q, %q]}}
machines:
  %q: {classes: [experiment]}
  %q: {classes: [production]}
queue: {never: [%q]}
`, project, host, selector, selector, host, selector, host, selector, selector)
	if _, err := n.Queue.SetPolicy(t.Context(), []byte(policy), 0); err != nil {
		t.Fatal(err)
	}
	inv := contract.Inventory{
		Kind:        contract.MachineKind{OS: "linux", Arch: "amd64", Platforms: []string{"cpu"}},
		LogicalCPUs: 8, RAMBytes: 32 << 30, Fingerprint: marker + "fingerprint",
		Tools:   []string{marker + "worker_tool"},
		Devices: []contract.Device{{ID: marker + "device", Platform: marker + "device_type"}},
	}
	report := func(seq uint64) {
		t.Helper()
		clock.Advance(5 * time.Second)
		_, err := n.Queue.Checkin(t.Context(), contract.Checkin{
			Machine: host, Session: marker + "session", Version: marker + "worker_version",
			Ledger: marker + "ledger", LedgerComplete: true, Inventory: &inv,
			Ready: []string{marker + "recipe"}, Cached: []string{marker + "cache"},
			Sample: contract.Sample{
				At: clock.Now(), Sequence: seq, FreeCPUs: 8,
				Owner: contract.OwnerPresence{OwnerHere: true, OnExternal: true},
				Pools: []contract.Pool{{Name: "ram", CapacityBytes: 32 << 30, FreeBytes: 32 << 30}},
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := n.Queue.Tick(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	report(1)
	if _, err := n.Queue.SetHostOff(t.Context(), contract.HostOff{Machine: host, Action: "hold", Hold: &contract.HostHold{
		Reason: marker + "hold", Until: clock.Now().Add(time.Hour),
		Only: []string{project + "/experiment", marker + "hold_project", "*/interactive"},
	}}); err != nil {
		t.Fatal(err)
	}
	job, err := n.Queue.Submit(t.Context(), contract.SubmitRequest{Spec: contract.Spec{
		Name: marker + "job", Project: project, SubmissionKey: marker + "submission",
		Run:              contract.RunSpec{Command: []string{"true", marker + "argument"}},
		Needs:            contract.ResourceNeeds{CPUCores: 1, MemoryGB: 1},
		ExcludedMachines: []string{selector},
	}})
	if err != nil {
		t.Fatal(err)
	}
	for seq := uint64(2); seq <= 8; seq++ {
		report(seq)
	}
	got, err := n.Queue.Job(t.Context(), job.ID)
	if err != nil || got.Machine != host {
		t.Fatalf("authored selectors prevented the real grant: machine=%q err=%v", got.Machine, err)
	}
	if err := closeNode(); err != nil {
		t.Fatal(err)
	}
	segments, err := filepath.Glob(filepath.Join(dir, "*.mpk.gz"))
	if err != nil || len(segments) != 1 {
		t.Fatalf("got %d segments: %v", len(segments), err)
	}
	file, err := os.Open(segments[0])
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	plain, err := gzip.NewReader(file)
	if err != nil {
		t.Fatal(err)
	}
	payload, err := io.ReadAll(plain)
	if err != nil {
		t.Fatal(err)
	}
	if err := plain.Close(); err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(payload, []byte(marker)) {
		t.Fatal("recording contains authored text")
	}
	if _, err := file.Seek(0, io.SeekStart); err != nil {
		t.Fatal(err)
	}
	reader, stream, err := planrecord.Read(file)
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Close()
	var tested bool
	for {
		var frame planrecord.Frame
		if err := reader.Decode(&frame); errors.Is(err, io.EOF) {
			break
		} else if err != nil {
			t.Fatal(err)
		}
		if !planrecord.SameActions(pour.New().Plan(frame.Input), frame.Plan) {
			t.Fatal("masked real queue pass chose different actions")
		}
		for _, j := range frame.Input.Jobs {
			if j.ID != job.ID || len(frame.Input.Machines) != 1 {
				continue
			}
			m := frame.Input.Machines[0]
			p := frame.Input.Policy
			if len(j.Excluded) != 1 || len(j.Allowed) != 1 || j.Allowed[0] != m.ID ||
				!slices.Contains(p.Allow[j.Project], j.Excluded[0]) ||
				!slices.Contains(p.StoredOn[j.Project], j.Excluded[0]) ||
				!slices.Contains(p.ClassAllow[j.Project][j.Class], m.ID) ||
				!slices.Contains(p.QueueNever, j.Excluded[0]) || j.Closed[j.Excluded[0]] == "" ||
				m.Holds.Blocking(j.Project, j.Class) != nil || m.Holds.Blocking(j.Project, "ci") == nil ||
				m.Sample.Owner.OwnerHere || m.Sample.Owner.OnExternal {
				t.Fatal("masking broke selector joins or retained owner data")
			}
			tested = true
		}
	}
	if !tested {
		t.Fatal("recording missed the submitted selector fixture")
	}
}
