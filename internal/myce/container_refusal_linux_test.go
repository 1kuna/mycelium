package myce

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// #2597: native jobs never hand work to a local container runtime, and a
// pressure stop learns "oom" only from attributable OOM evidence.
func TestNativeContainerRefusalAndOOMEvidence(t *testing.T) {
	t.Run("direct runtime launch is refused before start", func(t *testing.T) {
		q, _ := fixture(t)
		q.clock = RealClock{}
		dir := t.TempDir()
		runtime, marker := filepath.Join(dir, "docker"), filepath.Join(dir, "started")
		if err := os.WriteFile(runtime, []byte("#!/bin/sh\ntouch \"$1\"\n"), 0700); err != nil {
			t.Fatal(err)
		}
		s := cpuSpec(1, 1)
		s.Run.Command = []string{"sh", "-ec", `exec "docker" "$1"`, "sh", marker}
		s.Run.Env = map[string]string{"PATH": dir + ":/usr/bin:/bin"}
		j := submit(t, q, s)
		workerFixture(t, q)
		await(t, func() bool { return job(t, q, j.ID).State == "failed" })
		got := job(t, q, j.ID)
		if got.Attempt != 1 || got.StartedAt != nil || got.ExecutionCause == nil ||
			got.ExecutionCause.Class != jobContainerEscape || !strings.Contains(got.Reason, nativeContainerGuidance) {
			t.Fatalf("missing terminal refusal: %+v", got)
		}
		if got.ExecutionEvidence == nil || got.ExecutionEvidence.Main != executionNotStarted {
			t.Fatalf("missing prelaunch execution evidence: %+v", got.ExecutionEvidence)
		}
		if _, err := os.Stat(marker); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("fake runtime executed or stat failed: %v", err)
		}
	})
	t.Run("sidecar runtime launch is refused", func(t *testing.T) {
		if checkContainerCommands(RunSpec{Command: []string{"true"}, Sidecars: []NativeSidecar{{Command: []string{"podman", "run", "image"}}}}) == nil {
			t.Fatal("container sidecar went undetected")
		}
	})
	at, wrapperPeak := time.Unix(0, 0), 0.017
	for _, tc := range []struct {
		name, want string
		peak       *AttemptMemoryPeak
		reported   bool
	}{
		{name: "pressure without a peak", want: "unmeasured"},
		{name: "pressure with zero OOM events", want: "unmeasured", peak: &AttemptMemoryPeak{HostGB: &wrapperPeak, Events: &MemoryEventCounts{}}},
		{name: "worker-reported OOM", want: "oom", reported: true},
		{name: "attempt OOM kill", want: "oom", peak: &AttemptMemoryPeak{Events: &MemoryEventCounts{OOMKill: 1}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			q, _ := fixture(t)
			j := &Job{Attempt: 1, Machine: "synthetic", Session: "session", StartedAt: &at, Reason: memoryPressureCause}
			q.recordAttemptMemory(j, Result{MemoryPeak: tc.peak, Interrupted: true, OutOfMemory: tc.reported})
			if len(j.MemoryAttempts) != 1 || j.MemoryAttempts[0].LearningReason != tc.want {
				t.Fatalf("got %+v, want %s", j.MemoryAttempts, tc.want)
			}
		})
	}
}
