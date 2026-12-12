package core

import (
	"bytes"
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"mycelium/v7/contract"
	buildenv "mycelium/v7/env"
	"mycelium/v7/store"
)

func TestLeaderFileScanAllowsCheckin(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := newEnv(t)
		files := make([]contract.FileRef, 1024)
		for i := range files {
			files[i] = ref(i + 1)
		}
		if err := e.q.write(func(tx *store.Tx) error { return tx.SeeFiles(t0, files...) }); err != nil {
			t.Fatal(err)
		}
		v := newVoters(t, e)
		l := v.open(e.cfg)
		resume := make(chan struct{})
		paused := make(chan struct{})
		var count int
		var err error
		go func() {
			count, err = currentRows(t.Context(), l, func(q queueView) (int, error) {
				n := 0
				err := q.scanOldestFiles(func(contract.FileRef) {
					n++
					if n == len(files)/2 {
						close(paused)
						<-resume
					}
				})
				return n, err
			})
		}()
		v.drain()
		select {
		case <-paused:
		default:
			t.Fatalf("file scan never reached midpoint: %v", err)
		}
		if !l.q.mu.TryLock() {
			close(resume)
			v.drain()
			t.Fatal("file scan held the queue lock")
		}
		l.q.mu.Unlock()
		v.checkin(l, workerRound(1), false)
		close(resume)
		v.drain()
		if err != nil || count != len(files) {
			t.Fatalf("scan interrupted by check-in: %d %v", count, err)
		}
	})
}

func (v *voters) mutate(id string, fn func(context.Context) error) error {
	v.t.Helper()
	_, err := drive(v, func() (bool, error) {
		return false, fn(WithOperationID(v.t.Context(), id))
	})
	return err
}

func TestLeaderPolicyAndParity(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := newEnv(t)
		v := newVoters(t, e)
		l := v.open(e.cfg)
		doc := []byte(DefaultPolicy + "# first\n")
		ctx, cancel := context.WithCancel(WithOperationID(t.Context(), "policy"))
		defer cancel()
		done := make(chan error, 1)
		go func() { _, err := l.SetPolicy(ctx, doc, 0); done <- err }()
		v.holdProposal()
		if l.q.policy.Revision != 0 || len(done) != 0 {
			t.Fatal("published policy before commit")
		}
		cancel()
		if err := <-done; !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
		doc[0] = 'x'
		v.drain()
		if l.q.policy.Revision != 1 || l.q.policyDoc.YAML != DefaultPolicy+"# first\n" {
			t.Fatal("lost policy after caller cancellation")
		}
		set := func(id, yaml string, expected uint64) (contract.Policy, error) {
			return drive(v, func() (contract.Policy, error) {
				return l.SetPolicy(WithOperationID(t.Context(), id), []byte(yaml), expected)
			})
		}
		if _, err := set("stale", DefaultPolicy, 0); code(err) != contract.CodePolicyRevision {
			t.Fatalf("accepted stale policy revision: %v", err)
		}
		if _, err := set("second", DefaultPolicy, 1); err != nil {
			t.Fatal(err)
		}
		p := contract.ParityApproval{Project: "p", Work: "extension:task", Kind: "cpu", Evidence: "job"}
		add := func(ctx context.Context) error { return l.SetParity(ctx, p, false) }
		if err := v.mutate("add", add); err != nil {
			t.Fatal(err)
		}
		l = v.failover(e.cfg)
		before := l.applied
		if got, err := set("policy", DefaultPolicy+"# first\n", 0); err != nil || got.Revision != 1 ||
			l.q.policy.Revision != 2 || l.applied != before {
			t.Fatalf("old receipt changed policy: %+v %v", got, err)
		}
		if _, err := set("policy", DefaultPolicy, 0); !errors.Is(err, store.ErrOperationConflict) {
			t.Fatalf("changed policy reused receipt: %v", err)
		}
		read := func() ([]contract.ParityApproval, error) { return l.Parity(t.Context()) }
		if list, err := drive(v, read); err != nil || len(list) != 1 || list[0] != p {
			t.Fatalf("lost approval on election: %v %v", list, err)
		}
		remove := func(ctx context.Context) error { return l.SetParity(ctx, p, true) }
		if err := v.mutate("add", remove); !errors.Is(err, store.ErrOperationConflict) {
			t.Fatalf("removal reused approval receipt: %v", err)
		}
		if err := v.mutate("remove", remove); err != nil {
			t.Fatal(err)
		}
		if err := v.mutate("add", add); err != nil {
			t.Fatal(err)
		}
		if list, err := drive(v, read); err != nil || len(list) != 0 {
			t.Fatalf("approval replay undid removal: %v %v", list, err)
		}
	})
}

func TestLeaderExtensionMissingAsset(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := newEnv(t)
		v := newVoters(t, e)
		l := v.open(e.cfg)
		before := l.applied
		add := func(ctx context.Context) error {
			_, err := l.AddExtension(ctx, contract.Extension{Name: "task", Version: "1", Assets: contract.FileManifest{"input": ref(1)}})
			return err
		}
		if err := v.mutate("fresh", add); code(err) != contract.CodeArtifactUnknown ||
			l.applied != before || len(l.q.exts) != 0 {
			t.Fatalf("missing asset did not stop fresh registration: %v", err)
		}
		e.blobs.add(ref(1))
		if err := v.mutate("fresh", add); err != nil || len(l.q.exts) != 1 {
			t.Fatalf("registration after upload: %v", err)
		}
	})
}

func TestLeaderExtensionMaxLockfile(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := newEnv(t)
		e.cfg.Register = buildenv.Register
		v := newVoters(t, e)
		l := v.open(e.cfg)
		// The author accepts a 1 MiB lock. Registration also embeds it in
		// the environment recipe, before the journal captures the row.
		lock := bytes.Repeat([]byte(" "), 1<<20)
		copy(lock, "version = 1\n")
		ext := contract.Extension{Files: map[string][]byte{
			"uv.lock":        lock,
			"pyproject.toml": []byte("[project]\nname = 'demo'\n"),
			"extension.yaml": []byte(`name: demo
version: "1"
purpose: Exercise a bundled lock
variants:
  - target: {os: linux, arch: amd64, platform: cpu}
    environments:
      run: {lock_file: uv.lock, python: "3.12"}
    execution:
      main: {command: [python], environment: run}
`),
		}}
		add := func(ctx context.Context) error {
			_, err := l.AddExtension(ctx, ext)
			return err
		}
		if err := v.mutate("large", add); err != nil {
			t.Fatalf("maximum lock registration: %v", err)
		}
		before := l.applied
		l = v.failover(e.cfg)
		if err := v.mutate("large", add); err != nil || l.applied != before {
			t.Fatalf("lost registration receipt: %v", err)
		}
		got, err := drive(v, func() (contract.Extension, error) { return l.Extension(t.Context(), "demo@1") })
		if err != nil || len(got.Variants) != 1 || !bytes.Equal(got.Files["uv.lock"], lock) ||
			!bytes.Equal(got.Variants[0].Environments["run"].Files["uv.lock"], lock) {
			t.Fatalf("lost lock bytes after election: %v", err)
		}
	})
}

func TestLeaderExtensionPublication(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := newEnv(t)
		e.blobs.add(ref(1))
		e.blobs.block = make(chan struct{})
		v := newVoters(t, e)
		l := v.open(e.cfg)
		ext := contract.Extension{Name: "task", Version: "1", Assets: contract.FileManifest{"input": ref(1)}}
		add := func(ctx context.Context) error {
			_, err := l.AddExtension(ctx, ext)
			return err
		}
		done := make(chan error, 1)
		go func() { done <- add(WithOperationID(t.Context(), "blocked")) }()
		v.drain()
		if e.blobs.stats != 1 || !l.q.mu.TryLock() {
			t.Fatal("extension verification skipped or held queue lock")
		}
		l.q.mu.Unlock()
		v.checkin(l, workerRound(1), false)
		l.q.mu.Lock()
		l.q.epoch++
		l.q.fence[ref(1).SHA256] = l.q.epoch
		l.q.mu.Unlock()
		close(e.blobs.block)
		v.drain()
		if err := <-done; code(err) != contract.CodeFileStoreBusy {
			t.Fatalf("extension missed racing removal: %v", err)
		}
		go func() { done <- add(WithOperationID(t.Context(), "first")) }()
		v.holdProposal()
		if len(l.q.exts) != 0 || len(l.q.latestExt) != 0 {
			t.Fatal("published extension before commit")
		}
		v.drain()
		if err := <-done; err != nil || len(l.q.exts) != 1 || l.q.latestExt["task"] == "" {
			t.Fatalf("missing extension after commit: %v", err)
		}
		if got, err := drive(v, l.OldestFiles); err != nil || len(got) != 1 || got[0] != ref(1) {
			t.Fatalf("extension lost asset index: %v %v", got, err)
		}
		ext.Version = "2"
		if err := v.mutate("second", add); err != nil {
			t.Fatal(err)
		}
		newest := l.q.latestExt["task"]
		l = v.failover(e.cfg)
		ext.Version = "1"
		e.blobs.expire(ref(1))
		before := l.applied
		if err := v.mutate("first", add); err != nil || l.applied != before || e.blobs.stats != 3 ||
			l.q.latestExt["task"] != newest || l.q.exts[newest].Version != "2" {
			t.Fatalf("extension replay lost registration order or repeated verification: %v", err)
		}
		ext.Assets = nil
		if err := v.mutate("different", add); code(err) != "extension_version_conflict" {
			t.Fatalf("accepted changed extension version: %v", err)
		}
	})
}

func TestLeaderDeliveryReceipts(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := newEnv(t)
		v := newVoters(t, e)
		l := v.open(e.cfg)
		ctx := t.Context()
		register := func(ctx context.Context) error {
			return l.SetReceiver(ctx, "p", "submitted", contract.Receiver{URL: "https://example.invalid", Event: contract.EventSubmitted})
		}
		if err := v.mutate("register", register); err != nil {
			t.Fatal(err)
		}
		receive := func() (contract.Receiver, error) { return l.Receiver(ctx, "p", "submitted") }
		receiver, err := drive(v, receive)
		if err != nil || receiver.Registration == "" {
			t.Fatalf("missing registration: %v", err)
		}
		if err := v.mutate("complete", func(ctx context.Context) error {
			return l.SetReceiver(ctx, "p", "done", contract.Receiver{URL: "https://example.invalid/done"})
		}); err != nil {
			t.Fatal(err)
		}
		job, err := drive(v, func() (contract.Job, error) {
			return l.Submit(WithOperationID(ctx, "submit"), contract.SubmitRequest{Spec: spec("task"), NotifyTarget: "done"})
		})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := drive(v, func() (contract.Cancellation, error) {
			return l.Cancel(WithOperationID(ctx, "cancel"), job.ID)
		}); err != nil {
			t.Fatal(err)
		}
		submission := "job-submission/" + job.ID + "/submitted"
		record := func(prefix string, result contract.WebhookOutcome) {
			t.Helper()
			if err := v.mutate(prefix+"-submission", func(ctx context.Context) error {
				return l.RecordSubmissionDelivery(ctx, submission, result)
			}); err != nil {
				t.Fatal(err)
			}
			if err := v.mutate(prefix+"-completion", func(ctx context.Context) error {
				return l.RecordCompletionDelivery(ctx, job.ID, result)
			}); err != nil {
				t.Fatal(err)
			}
		}
		failed := contract.WebhookOutcome{Failures: 1, RetryAt: tptr(t0.Add(time.Minute))}
		record("failure", failed)
		l = v.failover(e.cfg)
		if err := v.mutate("register", register); err != nil {
			t.Fatal(err)
		}
		if current, err := drive(v, receive); err != nil || current != receiver {
			t.Fatalf("replay rotated receiver: %+v %v", current, err)
		}
		check := func(want int) {
			t.Helper()
			if n, err := drive(v, func() (int, error) { return l.FailedSubmissions(ctx) }); err != nil || n != want {
				t.Fatalf("failed submissions: %d, want %d, %v", n, want, err)
			}
			if n, err := drive(v, func() (int, error) { return l.FailedCompletions(ctx, t0) }); err != nil || n != want {
				t.Fatalf("failed completions: %d, want %d, %v", n, want, err)
			}
		}
		check(1)
		record("ack", contract.WebhookOutcome{Delivered: true})
		before := l.applied
		record("failure", failed)
		if l.applied != before {
			t.Fatal("replayed delivery consumed a new sequence")
		}
		check(0)
	})
}

func TestLeaderMachineControls(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e, v, l, r := runningResult(t)
		ctx := t.Context()
		leave := func() (bool, error) {
			return l.Leave(WithOperationID(ctx, "leave"), r.Machine, false)
		}
		if waiting, err := drive(v, leave); err != nil || !waiting || !l.q.machines[r.Machine].rec.Leaving {
			t.Fatalf("leave failed to drain: %t %v", waiting, err)
		}
		off := contract.HostOff{Machine: r.Machine, Off: true, Stop: true}
		set := func() (contract.HostState, error) {
			return l.SetHostOff(WithOperationID(ctx, "off"), off)
		}
		if st, err := drive(v, set); err != nil || st.Off != "maintenance" || len(st.Running) != 1 {
			t.Fatalf("lost host state during stop: %+v %v", st, err)
		}
		l = v.failover(e.cfg)
		before := l.applied
		if waiting, err := drive(v, leave); err != nil || !waiting || l.applied != before {
			t.Fatalf("recomputed leave receipt after stop: %t %v", waiting, err)
		}
		c := workerRound(3)
		c.Attempts = []contract.AttemptReport{running(r.Ref)}
		got := v.checkin(l, c, false)
		stop := find(got, contract.ActStop)
		if !got.Leaving || got.Off != "maintenance" || stop == nil || stop.Cause != contract.StopOff {
			t.Fatalf("lost maintenance stop on election: %+v", got)
		}
		r.Success, r.Outputs = false, nil
		if err := v.complete(l, r); err != nil {
			t.Fatal(err)
		}
		before = l.applied
		if st, err := drive(v, set); err != nil || len(st.Running) != 0 || l.applied != before {
			t.Fatalf("maintenance replay returned obsolete custody: %+v %v", st, err)
		}
		off.Device = "gpu"
		if _, err := drive(v, set); !errors.Is(err, store.ErrOperationConflict) {
			t.Fatalf("changed device reused maintenance receipt: %v", err)
		}
	})
}

func TestLeaderLeaveRetainsFence(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := newEnv(t)
		v := newVoters(t, e)
		l := v.open(e.cfg)
		first := workerRound(1)
		v.checkin(l, first, false)
		next := workerRound(1)
		next.PreviousSession, next.Session = first.Session, "second"
		v.checkin(l, next, false)
		e.clock.Advance(3 * machineLossGrace)
		leave := func() (bool, error) {
			return l.Leave(WithOperationID(t.Context(), "leave"), first.Machine, true)
		}
		if waiting, err := drive(v, leave); err != nil || waiting || l.q.machines[first.Machine] != nil {
			t.Fatalf("silent machine survived leave: %v", err)
		}
		first.Round, first.PreviousSession = 9, next.Session
		v.rejectCheckin(l, first)
		l = v.failover(e.cfg)
		if l.q.machines[first.Machine] != nil {
			t.Fatal("forgotten inventory returned after election")
		}
		v.rejectCheckin(l, first)
		next.Round, next.PreviousSession = 2, ""
		v.checkin(l, next, false)
		if _, err := drive(v, leave); err != nil || l.q.machines[first.Machine].rec.Leaving {
			t.Fatalf("leave replay affected returning machine: %v", err)
		}
	})
}

func TestLeaderSleepReplay(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e, v, l, r := runningResult(t)
		n := contract.SleepNotice{Machine: r.Machine, Session: r.Session}
		sleep := func(ctx context.Context) error { return l.Sleep(ctx, n) }
		done := make(chan error, 1)
		go func() { done <- sleep(WithOperationID(t.Context(), "sleep")) }()
		v.holdProposal()
		if l.q.machines[r.Machine].lost || !l.q.attempts[store.AttemptID(r.Ref)].Executable() {
			t.Fatal("sleep published before commit")
		}
		v.drain()
		if err := <-done; err != nil || !l.q.machines[r.Machine].lost {
			t.Fatalf("sleep failed to withdraw capacity: %v", err)
		}
		l = v.failover(e.cfg)
		if j := l.q.jobs[r.Ref.Job]; j.State != contract.StateQueued || j.Losses != 0 || j.InfraRetries != 0 {
			t.Fatalf("sleep failed to move without charging retries: %+v", j)
		}
		v.checkin(l, workerRound(3), false)
		if err := v.mutate("idle", sleep); err != nil || !l.q.machines[r.Machine].lost {
			t.Fatalf("idle sleep did not publish: %v", err)
		}
		v.checkin(l, workerRound(4), false)
		before := l.applied
		for _, id := range []string{"sleep", "idle"} {
			if err := v.mutate(id, sleep); err != nil || l.q.machines[r.Machine].lost || l.applied != before {
				t.Fatalf("sleep replay hid fresh capacity: %v", err)
			}
		}
		n.Session = "wrong"
		if err := v.mutate("stale", sleep); !errors.Is(err, contract.ErrStale) {
			t.Fatalf("accepted stale sleep: %v", err)
		}
	})
}
