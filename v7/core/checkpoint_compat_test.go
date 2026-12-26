package core

import (
	"os"
	"os/exec"
	"slices"
	"testing"
	"time"

	"mycelium/v7/contract"
)

// For a rollback test compile this test file with the previous release's
// core package (go test -c) and point MYCE_TEST_PREVIOUS_CORE at that binary.
// Without it, exercise the same disk transitions with the current queue.
func TestCheckpointAcrossReleases(t *testing.T) {
	shared, uploading := ref(100), ref(200)
	previous := func(e *env, sender contract.AttemptRef) {
		e.blobs.add(shared, uploading)
		e.checkin("c", "s1", running(sender))
		must(t, e.complete("c", "s1", sender, false, contract.OutcomeHostFault, nil))
		gone, err := e.q.CondemnFiles(e.ctx, time.Time{})
		must(t, err)
		if slices.Contains(gone, uploading) {
			t.Fatal("ending the interrupted upload expired another job's result")
		}
		must(t, e.q.FinishFileSweep(e.ctx, nil))
		producer := spec("producer")
		producer.AllowedMachines = []string{"b"}
		e.submit(producer)
		r := e.start("b", "s1")
		must(t, e.complete("b", "s1", r, true, contract.OutcomeAccepted, contract.FileManifest{"output": shared}))
	}
	if db := os.Getenv("MYCE_TEST_ROLLBACK_DB"); db != "" {
		previous(envFromDB(t, db), contract.AttemptRef{Job: os.Getenv("MYCE_TEST_SENDER"), Attempt: 1})
		return
	}
	e := newEnv(t)
	e.blobs.add(shared, uploading, ref(1), ref(2))
	e.submit(spec("first"))
	must(t, e.complete("b", "s1", e.start("b", "s1"), true, contract.OutcomeAccepted, contract.FileManifest{"output": uploading}))
	s := spec("train")
	s.Resumable, s.CheckpointPolicy = true, "local_files"
	s.AllowedMachines = []string{"a"}
	e.submit(s)
	at := e.start("a", "s1")
	save := func(n int, files contract.FileManifest) {
		ack, err := e.q.PublishCheckpoint(e.ctx, contract.CheckpointPublication{Ref: at, Machine: "a", Session: "s1", Marker: ref(n),
			Checkpoint: contract.FileCheckpoint{Generation: int64(n), Files: files}})
		must(t, err)
		if !ack.Accepted {
			t.Fatalf("save %d refused", n)
		}
	}
	save(1, contract.FileManifest{"generation-1/x": shared})
	s.AllowedMachines = []string{"c"}
	e.submit(s)
	sender := e.start("c", "s1")
	_, err := e.q.PublishCheckpoint(e.ctx, contract.CheckpointPublication{Ref: sender, Machine: "c", Session: "s1",
		Checkpoint: contract.FileCheckpoint{Generation: 1}, Sending: []contract.FileRef{uploading}})
	must(t, err)
	must(t, e.q.Close())
	if binary := os.Getenv("MYCE_TEST_PREVIOUS_CORE"); binary != "" {
		cmd := exec.Command(binary, "-test.run=^TestCheckpointAcrossReleases$")
		cmd.Env = append(os.Environ(), "MYCE_TEST_ROLLBACK_DB="+e.cfg.DB, "MYCE_TEST_SENDER="+sender.Job)
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("previous queue: %v\n%s", err, out)
		}
	} else {
		e.open()
		previous(e, sender)
		must(t, e.q.Close())
	}
	e.open()
	e.checkin("a", "s1", running(at))
	save(2, contract.FileManifest{"generation-2/y": uploading})
	gone, err := e.q.CondemnFiles(e.ctx, time.Time{})
	must(t, err)
	if slices.Contains(gone, shared) || slices.Contains(gone, uploading) {
		t.Fatalf("expired a retained result across rollback: %v", gone)
	}
}
