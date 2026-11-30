package myce

import (
	"strconv"
	"testing"
	"time"
)

func TestLocalFileCheckpointAssignmentUsesHostInterruptionHistory(t *testing.T) {
	q, clock := fixture(t)
	for i, exposure := range []time.Duration{time.Minute, 15 * time.Minute} {
		m := machine("checkpoint-worker-"+strconv.Itoa(i), "fake")
		m.Capabilities = append(m.Capabilities, localFilesProtocol)
		check(t, q, m, nil)
		started := clock.Now()
		clock.Advance(exposure)
		if err := q.update(func() error {
			q.recordHostRun(&Job{Machine: m.ID, Session: m.Session, StartedAt: &started}, clock.Now(), true)
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		s := spec("experiment")
		s.Name = "checkpoint-" + strconv.Itoa(i)
		s.AllowedMachines = []string{m.ID}
		s.Advanced = &Advanced{Resumable: true, CheckpointPolicy: "local_files"}
		submit(t, q, s)
		got := check(t, q, m, nil).Job
		if got == nil || got.CheckpointInterruptionSeconds != exposure.Seconds() {
			t.Fatalf("worker assignment must receive its host's measured interval, want %v: %+v", exposure, got)
		}
	}
}
