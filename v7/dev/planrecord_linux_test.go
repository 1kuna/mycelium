package dev

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/klauspost/compress/zstd"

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
	segments, err := filepath.Glob(filepath.Join(dir, "*.mpk.zst"))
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
		API: api.Options{Release: marker + "release", Local: &contract.CompactLocal{Host: host}},
	})
	if err != nil {
		t.Fatal(err)
	}
	closeNode := sync.OnceValue(n.Close)
	defer func() { _ = closeNode() }()

	policy := fmt.Sprintf(`version: 1
extension_device_holds:
  - machine: %q
    identity: %q
    digest: %q
projects:
  %q:
    allowed_machines: [%q, %q]
    stored_on: [%q]
    classes: {experiment: {allowed_machines: [%q, %q]}}
machines:
  %q: {classes: [experiment]}
  %q: {classes: [production]}
queue: {never: [%q]}
`, selector, marker+"held_device", strings.Repeat("a", 64), project, host, selector, selector, host, selector, host, selector, selector)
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
			Ready: []string{
				marker + "recipe",
				"qualified:" + strings.Repeat("b", 64) + "/linux/amd64/cpu/-731947612345",
				"check_failed:" + strings.Repeat("c", 64) + "/linux/amd64/cpu/731947612346",
				"qualified:" + strings.Repeat("d", 64) + "/os_segment_marker/arch_segment_marker/platform_segment_marker/731947612347",
				"qualified:" + strings.Repeat("e", 64) + "/linux/amd64/cpu/0/cuda:731947612348",
			}, Cached: []string{marker + "cache", "files/" + strings.Repeat("f", 64)},
			Sample: contract.Sample{
				At: clock.Now(), Sequence: seq, FreeCPUs: 8,
				Owner: contract.OwnerPresence{OwnerHere: true, OnExternal: true},
				Disk:  []contract.DiskVolume{{ID: "cuda:731947612349", TotalBytes: 32 << 30, FreeBytes: 32 << 30, RoomBytes: 32 << 30}},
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
		AllowedMachines:  []string{host, selector},
		ExcludedMachines: []string{selector},
	}})
	if err != nil {
		t.Fatal(err)
	}
	pinned, err := n.Queue.Submit(t.Context(), contract.SubmitRequest{Spec: contract.Spec{
		Name: marker + "pinned", Project: project, SubmissionKey: marker + "pinned",
		Run:      contract.RunSpec{Command: []string{"true"}},
		Needs:    contract.ResourceNeeds{CPUCores: 1, MemoryGB: 1},
		Advanced: &contract.Advanced{Pin: &contract.Pin{Host: host, Reason: marker + "pin"}},
	}})
	if err != nil {
		t.Fatal(err)
	}
	// The recorder drops offers while its pending slot is occupied. Drive
	// passes until the writer has recorded a frame with both fixtures.
	deadline := time.Now().Add(5 * time.Second)
	for seq := uint64(2); ; seq++ {
		report(seq)
		if recordingHasSelectorFixtures(t, dir, job.ID, pinned.ID) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("recording missed the submitted selector or pin fixture")
		}
		time.Sleep(10 * time.Millisecond)
	}
	got, err := n.Queue.Job(t.Context(), job.ID)
	if err != nil || got.Machine != host {
		t.Fatalf("authored selectors prevented the real grant: machine=%q err=%v", got.Machine, err)
	}
	if err := closeNode(); err != nil {
		t.Fatal(err)
	}
	segments, err := filepath.Glob(filepath.Join(dir, "*.mpk.zst"))
	if err != nil || len(segments) != 1 {
		t.Fatalf("got %d segments: %v", len(segments), err)
	}
	file, err := os.Open(segments[0])
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	plain, err := zstd.NewReader(file, zstd.WithDecoderConcurrency(1))
	if err != nil {
		t.Fatal(err)
	}
	payload, err := io.ReadAll(plain)
	if err != nil {
		t.Fatal(err)
	}
	plain.Close()
	// Search the pieces as well. A parser that copies only an index,
	// digest, or one variant segment must still fail this test.
	for _, piece := range []string{
		marker, "_segment_marker", "73194761234",
		strings.Repeat("a", 64), strings.Repeat("b", 64), strings.Repeat("c", 64),
		strings.Repeat("d", 64), strings.Repeat("e", 64), strings.Repeat("f", 64),
	} {
		if bytes.Contains(payload, []byte(piece)) {
			t.Fatal("recording contains authored text or one segment of it")
		}
	}
	if _, err := file.Seek(0, io.SeekStart); err != nil {
		t.Fatal(err)
	}
	reader, stream, err := planrecord.Read(file)
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Close()
	var tested, testedPin bool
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
			if len(frame.Input.Machines) != 1 {
				continue
			}
			m := frame.Input.Machines[0]
			if j.ID == pinned.ID {
				if j.PinHost != m.ID || !slices.Equal(j.Allowed, []string{m.ID}) {
					t.Fatal("masking broke the host pin")
				}
				testedPin = true
			}
			if j.ID != job.ID {
				continue
			}
			p := frame.Input.Policy
			if frame.Input.StoreHost != m.ID ||
				len(j.Excluded) != 1 || len(j.Allowed) != 1 || j.Allowed[0] != m.ID ||
				len(p.ExtensionDeviceHolds) != 1 || p.ExtensionDeviceHolds[0].Machine != j.Excluded[0] ||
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
	if !tested || !testedPin {
		t.Fatal("recording missed the submitted selector or pin fixture")
	}
}

func recordingHasSelectorFixtures(t *testing.T, dir, job, pinned string) bool {
	t.Helper()
	segments, err := filepath.Glob(filepath.Join(dir, "*.mpk.zst"))
	if err != nil {
		t.Fatal(err)
	}
	if len(segments) == 0 {
		return false
	}
	data, err := os.ReadFile(segments[len(segments)-1])
	if err != nil {
		t.Fatal(err)
	}
	if len(data) == 0 {
		return false
	}
	decode, stream, err := planrecord.Read(bytes.NewReader(data))
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Close()
	for {
		var frame planrecord.Frame
		if err := decode.Decode(&frame); errors.Is(err, io.EOF) {
			return false
		} else if err != nil {
			t.Fatal(err)
		}
		if slices.ContainsFunc(frame.Input.Jobs, func(j contract.JobView) bool { return j.ID == job }) &&
			slices.ContainsFunc(frame.Input.Jobs, func(j contract.JobView) bool { return j.ID == pinned }) {
			return true
		}
	}
}
