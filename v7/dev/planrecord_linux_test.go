package dev

import (
	"errors"
	"io"
	"os"
	"path/filepath"
	"reflect"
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
		if !reflect.DeepEqual(replay.Starts, frame.Plan.Starts) || !reflect.DeepEqual(replay.Stops, frame.Plan.Stops) {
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
