package core

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"io"
	"maps"
	"net"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"mycelium/v7/api"
	"mycelium/v7/client"
	"mycelium/v7/contract"
	"mycelium/v7/files"
	"mycelium/v7/install"
	"mycelium/v7/internal/command"
	"mycelium/v7/internal/memberfs"
	"mycelium/v7/internal/membertest"
	"mycelium/v7/internal/paged"
	"mycelium/v7/shared"
	"mycelium/v7/store"
)

func TestMemberFailover(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 75*time.Second)
	defer cancel()

	var certs [3]tls.Certificate
	var addresses [3][3]string
	var listeners []net.Listener
	for i := range certs {
		certs[i] = membertest.Identity(t, shared.PeerName([16]byte{1}, uint64(i+1)), uint64(i+1))
		for j := range certs {
			if i == j {
				continue
			}
			l, err := net.Listen("tcp", "127.0.0.1:0")
			must(t, err)
			listeners = append(listeners, l)
			addresses[i][j] = l.Addr().String()
		}
	}
	for _, l := range listeners {
		must(t, l.Close())
	}
	e := newEnv(t)
	job := spec("restore")
	job.Resumable, job.CheckpointPolicy = true, "local_files"
	e.submit(job)
	grant := e.start("publisher", "session")
	e.blobs.add(ref(1), ref(2))
	queued := e.submit(spec("controls"))
	must(t, e.q.Close())
	source, err := store.Open(e.cfg.DB, contract.SystemClock{})
	must(t, err)
	defer source.Close()
	journal, err := source.StartJournal()
	must(t, err)
	defer journal.Close()
	const inventory = "test inventory"
	events := make(chan *Member, 3)
	for i, cert := range certs {
		id := uint64(i + 1)
		dir := t.TempDir()
		paths := memberfs.Paths{Queue: filepath.Join(dir, "queue.db"), Log: filepath.Join(dir, "raft.db")}
		_, err := journal.BackupSeed(ctx, paths)
		must(t, err)
		seed, err := store.OpenSeed(paths.Queue)
		must(t, err)
		data, err := paged.Open(t.TempDir(), [16]byte{1}, paged.Limits{DiskBytes: 512 << 20, SnapshotBytes: 128 << 20, PinnedBytes: 128 << 20, Lifetime: time.Minute})
		must(t, err)
		t.Cleanup(func() { data.Close() })
		must(t, seed.ConvertSeed(ctx, data))
		must(t, seed.Close())
		enrollment := shared.Enrollment{Voters: [3]uint64{1, 2, 3}, Paths: paths, Data: data}
		if i == 0 {
			must(t, enrollment.Seal(ctx, journal, strings.NewReader(inventory)))
		}
		identity, err := enrollment.Provision(ctx, journal, id, strings.NewReader(inventory))
		must(t, err)
		cfg := shared.MemberConfig{
			ReplicaID: identity, Seed: data.Current(), Log: paths.Log, Identity: cert,
			Clock: contract.SystemClock{}, Tick: 50 * time.Millisecond,
			LocalTimeout: 3 * time.Second, CommitTimeout: 5 * time.Second,
			ReplayFixed: time.Second, ReplayStep: time.Millisecond,
			BulkBytesPerSecond: 64 << 20, SnapshotBytes: 128 << 20,
		}
		for j, other := range certs {
			if i != j {
				cfg.Peers = append(cfg.Peers, shared.Peer{Member: uint64(j + 1), Certificate: other.Leaf, Listen: addresses[i][j], Address: addresses[j][i]})
			}
		}
		m, err := OpenMember(ctx, cfg, data, t.TempDir(), Config{Blobs: e.blobs}, api.Alerts, install.OrderedSetting)
		must(t, err)
		t.Cleanup(func() {
			if err := m.Close(); err != nil {
				t.Error(err)
			}
		})
		go func() {
			for {
				select {
				case <-m.LeadershipChanged():
					select {
					case events <- m:
					case <-ctx.Done():
						return
					}
				case <-m.Done():
					return
				}
			}
		}()
	}
	var evidence contract.WorkerVersion
	var previous uint64
	var submitted string
	blobs, err := files.OpenStore(t.TempDir(), 0)
	must(t, err)
	const state = "accepted checkpoint bytes"
	stateRef := contract.FileRef{SHA256: contract.VersionOf([]byte(state)).Digest, SizeBytes: int64(len(state))}
	must(t, blobs.Put(ctx, strings.NewReader(state), stateRef))
	e.blobs.add(stateRef)
	checkpoint := contract.FileCheckpoint{Generation: 1, Files: contract.FileManifest{"generation-1/state": stateRef}}
	request := contract.SubmitRequest{Spec: spec("admit")}
	request.Spec.SubmissionKey = "retry"
	request.NotifyTarget = "done"
	request.Spec.Files = contract.FileManifest{"input": ref(3)}
	e.blobs.add(ref(3))
	completion := contract.AttemptResult{Ref: grant, Machine: "publisher", Session: "session", Success: true, Released: true}
	for round := uint64(1); round <= 2; round++ {
		var leader *Member
		for leader == nil {
			select {
			case m := <-events:
				if m.LeaderTerm() > previous {
					leader = m
				}
			case <-ctx.Done():
				t.Fatal("no elected successor", ctx.Err())
			}
		}
		term := leader.LeaderTerm()
		if round == 1 {
			must(t, leader.SetReceiver(ctx, "p", "new", contract.Receiver{URL: "https://example.invalid/new", Event: contract.EventSubmitted}))
			must(t, leader.SetReceiver(ctx, "p", "done", contract.Receiver{URL: "https://example.invalid/done"}))
			_, err := leader.AddExtension(ctx, demandBundle(1))
			must(t, err)
		}
		ext, err := leader.Extension(ctx, "shared@1")
		must(t, err)
		if len(ext.Files) == 0 || len(ext.Variants[0].Environments["one"].Files) == 0 {
			t.Fatal("lost extension bundle")
		}
		admitted, err := leader.Submit(ctx, request)
		must(t, err)
		if round == 1 {
			submitted = admitted.ID
			e.blobs.expire(ref(3))
			testMemberDelivery(t, ctx, leader, admitted.ID)
		} else if admitted.ID != submitted {
			t.Fatal("keyed retry created another job")
		}
		if round == 1 {
			must(t, leader.SetSetting(ctx, "change", []byte("true")))
			must(t, leader.FileStored(ctx, ref(1)))
			ack, err := leader.PublishCheckpoint(ctx, contract.CheckpointPublication{
				Ref: grant, Machine: completion.Machine, Session: completion.Session, Marker: ref(2),
				Checkpoint: checkpoint,
			})
			must(t, err)
			if !ack.Accepted || ack.Generation != 1 {
				t.Fatalf("checkpoint acknowledgement %+v", ack)
			}
		}
		must(t, leader.Complete(ctx, completion))
		must(t, leader.PruneRecords(ctx))
		done, err := leader.Job(ctx, grant.Job[:len(grant.Job)-1])
		must(t, err)
		if done.ID != grant.Job || done.State != contract.StateSucceeded || done.Progress != checkpoint.Generation {
			t.Fatalf("completed job %s state %s progress %d", done.ID, done.State, done.Progress)
		}
		if round == 1 {
			testMemberCheckpointMirror(t, ctx, leader, blobs, done.ID, checkpoint)
		}
		page, err := leader.Ledger(ctx, grant.Job, 0, -1, 1)
		must(t, err)
		if !page.Complete || len(page.Entries) != 1 || !page.HasMore {
			t.Fatalf("ledger %+v", page)
		}
		if round == 1 {
			paused, err := leader.Pause(ctx, queued.ID, contract.PauseJobRequest{Reason: "defer"})
			must(t, err)
			if paused.Pause == nil || paused.Pause.Reason != "defer" {
				t.Fatal("pause missing")
			}
			resumed, err := leader.Resume(ctx, queued.ID, contract.ResumeJobRequest{IfRevision: paused.PauseRevision})
			must(t, err)
			if resumed.Pause != nil {
				t.Fatal("resume missing")
			}
		}
		cursor := leader.EventSequence()
		ack, err := leader.Cancel(ctx, queued.ID)
		must(t, err)
		if ack.JobID == nil || *ack.JobID != queued.ID || !ack.WillNotRun {
			t.Fatalf("cancel %+v", ack)
		}
		if round == 1 {
			stream, err := leader.Events(ctx, cursor+1)
			must(t, err)
			select {
			case e, ok := <-stream.Events:
				if !ok || e.Job != queued.ID || e.Seq != cursor+1 || e.Kind != "job" {
					t.Fatalf("cursor replay %+v", e)
				}
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
		}
		status, err := leader.View(ctx)
		must(t, err)
		if status.Retained < 2 {
			t.Fatalf("retained %d", status.Retained)
		}
		wait, err := leader.Wait(ctx, contract.WaitRequest{IDs: []string{queued.ID}})
		must(t, err)
		if len(wait.Jobs) != 1 || wait.Jobs[0].State != contract.StateCancelled {
			t.Fatal("missing cancelled job")
		}
		reused, err := leader.FileReused(ctx, ref(1))
		must(t, err)
		if !reused {
			t.Fatal("lost indexed file")
		}
		value, err := leader.Setting(ctx, "change")
		must(t, err)
		if string(value) != "true" {
			t.Fatalf("term %d lost setting", term)
		}
		report := workerRound(1)
		raw, err := json.Marshal(report.DetachEvidence())
		must(t, err)
		if round == 1 {
			server := httptest.NewServer(api.Handler(e.q, e.blobs, api.Options{Token: "worker", WorkerTransfer: leader}))
			defer server.Close()
			transfer, err := client.New(client.Config{Queue: server.URL, Token: "worker"})
			must(t, err)
			raw = append(raw, ' ', '\n')
			evidence, err = transfer.PublishEvidence(ctx, raw)
			must(t, err)
			if evidence != contract.VersionOf(raw) {
				t.Fatalf("changed evidence: %+v", evidence)
			}
		} else {
			report.Retry = true
		}
		report.Evidence = &evidence
		reply, err := leader.Checkin(ctx, report)
		must(t, err)
		if reply.Binding == nil || reply.Binding.Term != term || reply.Binding.Replayed != (round == 2) {
			t.Fatalf("wrong binding %+v", reply.Binding)
		}
		host, err := leader.HostState(ctx, report.Machine)
		must(t, err)
		if host.Machine != report.Machine {
			t.Fatal("lost machine registration")
		}
		// A view after an accepted, non-replayed check-in shows the machine fresh.
		if round == 1 {
			view, err := leader.View(ctx)
			must(t, err)
			if !slices.ContainsFunc(view.Machines, func(m contract.MachineView) bool { return m.ID == report.Machine && m.Fresh }) {
				t.Fatalf("checked-in machine not fresh in view: %+v", view.Machines)
			}
			pipeline := contract.Spec{Project: "p", SubmissionKey: "preview", Pipeline: &contract.PipelineSpec{
				Stages: []contract.PipelineStage{{Name: "stage", Job: spec("app"), Batch: contract.PipelineBatch{Protocol: 1, MaxItems: 1}}},
				Tasks:  []contract.PipelineTask{{Key: "one"}},
			}}
			if r := previewSpec(t, view, pipeline); len(r.Targets) != 0 || len(r.Findings) != 1 || !strings.Contains(r.Findings[0].Problem, "single-writer") {
				t.Errorf("multi-member pipeline preview: %+v", r)
			}
			// The replicated planner replays historical grants that treated
			// the target list as destinations. Don't let a new job write a
			// save on an untested origin and cross that boundary.
			restore := spec("restore")
			restore.Resumable, restore.CheckpointPolicy = true, "local_files"
			restore.ResumeCompatibility = &contract.ResumeCompatibility{CheckpointFormat: "json", ResultContract: "orders",
				Targets: []contract.ResumeTarget{{Target: contract.ExecutionTarget{OS: "darwin", Arch: "arm64", Platform: "cpu"}, Environment: "none", ResultCheck: "restore"}}}
			if r := previewSpec(t, view, restore); len(r.Targets) != 0 || len(r.Findings) != 1 || r.Findings[0].Field != "resume_compatibility" {
				t.Errorf("multi-member restore preview: %+v", r)
			}
			if _, err := leader.Submit(ctx, contract.SubmitRequest{Spec: restore}); code(err) != contract.CodeCheckpointPolicy {
				t.Fatalf("untested checkpoint writer: %v", err)
			}
			local := contract.ExecutionTarget{OS: "linux", Arch: "amd64", Platform: "cpu"}
			restore.ResumeCompatibility.Targets = append(restore.ResumeCompatibility.Targets, contract.ResumeTarget{Target: local, Environment: "none", ResultCheck: "restore"})
			restore.Targets = []contract.ExecutionTarget{local, restore.ResumeCompatibility.Targets[0].Target}
			if r := previewSpec(t, view, restore); len(r.Findings) != 0 || len(r.Targets) == 0 {
				t.Errorf("explicit tested restore pair: %+v", r)
			}
		}
		approval := contract.ParityApproval{Project: "sample", Work: "demo", Kind: "cpu", Evidence: "fixture"}
		if round == 1 {
			must(t, leader.SetParity(ctx, approval, false))
		} else {
			approvals, err := leader.Parity(ctx)
			must(t, err)
			if len(approvals) != 1 || approvals[0].Evidence != approval.Evidence {
				t.Fatalf("lost approval: %+v", approvals)
			}
			must(t, leader.SetParity(ctx, approval, true))
			_, err = leader.SetHostOff(ctx, contract.HostOff{Machine: report.Machine, Off: true})
			must(t, err)
			_, err = leader.Leave(ctx, report.Machine, true)
			must(t, err)
		}
		must(t, leader.Tick(ctx))
		if round == 1 {
			// The timer pass runs off the executor. An idle tick takes no
			// decision; a due timer is still ordered and applied.
			idle := leader.exec.data.Current()
			must(t, leader.Tick(ctx))
			if leader.exec.data.Current() != idle {
				t.Fatal("an idle tick took a decision")
			}
			timed, err := leader.Submit(ctx, contract.SubmitRequest{Spec: spec("timer")})
			must(t, err)
			until := time.Now().Add(20 * time.Millisecond)
			_, err = leader.Pause(ctx, timed.ID, contract.PauseJobRequest{Reason: "timer", Until: &until})
			must(t, err)
			time.Sleep(time.Until(until) + 5*time.Millisecond)
			if due, err := leader.timersDue(ctx, term); err != nil || !due {
				t.Fatalf("due pause timer not seen: %v", err)
			}
			must(t, leader.Tick(ctx))
			if j, err := leader.Job(ctx, timed.ID); err != nil || j.State == contract.StatePaused {
				t.Fatalf("due pause timer did not fire: %s %v", j.State, err)
			}
			// The latest decision submitted this job. The finished-job index
			// still trails it, and the check must see the job anyway.
			late := spec("give-up")
			deadline := time.Now().Add(20 * time.Millisecond)
			late.Advanced = &contract.Advanced{GiveUpAt: &deadline}
			doomed, err := leader.Submit(ctx, contract.SubmitRequest{Spec: late})
			must(t, err)
			time.Sleep(time.Until(deadline) + 5*time.Millisecond)
			indexAt := func() uint64 {
				leader.exec.finished.mu.Lock()
				defer leader.exec.finished.mu.Unlock()
				return leader.exec.finished.st.index
			}
			trailing := indexAt()
			if due, err := leader.timersDue(ctx, term); err != nil || !due {
				t.Fatalf("give-up time on the newest job not seen: %v", err)
			}
			// Only decisions advance the shared index: a reader that took
			// its lock across page reads could wait on a decision holding
			// the store's one connection while that decision waits on it.
			if got := indexAt(); got != trailing {
				t.Fatalf("tick check moved the shared index from %d to %d", trailing, got)
			}
			must(t, leader.Tick(ctx))
			if j, err := leader.Job(ctx, doomed.ID); err != nil || !j.State.Terminal() {
				t.Fatalf("give-up time did not fire: %s %v", j.State, err)
			}
		}
		file, found, err := leader.IndexedFile(ref(1).SHA256)
		must(t, err)
		if !found || file != ref(1) {
			t.Fatal("checkpoint missing from the cold index")
		}
		must(t, leader.ExpireFiles(ctx, time.Now().Add(-DefaultFileRetention)))
		must(t, leader.ReclaimFiles(ctx, func(_ context.Context, target SweepTarget) error {
			t.Fatalf("unexpected removal %v", target.Ref)
			return nil
		}))
		previous = term
		must(t, leader.Close())
	}
}

const memberTestReadLifetime = 500 * time.Millisecond

type blockedCheckpointCopy struct {
	contract.Blobs
	started chan struct{}
	resume  chan struct{}
}

func (b *blockedCheckpointCopy) Open(ctx context.Context, ref contract.FileRef) (io.ReadCloser, error) {
	r, err := b.Blobs.Open(ctx, ref)
	if err != nil || b.started == nil {
		return r, err
	}
	copy := &checkpointCopyReader{ReadCloser: r, ctx: ctx, started: b.started, resume: b.resume}
	b.started = nil
	return copy, nil
}

type checkpointCopyReader struct {
	io.ReadCloser
	ctx     context.Context
	started chan struct{}
	resume  <-chan struct{}
	wrote   bool
}

func (r *checkpointCopyReader) Read(p []byte) (int, error) {
	if !r.wrote {
		r.wrote = true
		return r.ReadCloser.Read(p[:1])
	}
	if r.started != nil {
		close(r.started)
		r.started = nil
		select {
		case <-r.ctx.Done():
			return 0, r.ctx.Err()
		case <-r.resume:
		}
	}
	return r.ReadCloser.Read(p)
}

func TestMemberMirrorRenewsDuringCopy(t *testing.T) {
	env := newEnv(t)
	job := spec("mirror")
	job.Resumable, job.CheckpointPolicy = true, "local_files"
	env.submit(job)
	grant := env.start("publisher", "session")
	limits := paged.Limits{DiskBytes: 512 << 20, SnapshotBytes: 128 << 20, PinnedBytes: 128 << 20, Lifetime: memberTestReadLifetime}
	replica, _, _ := migrateInto(t, env, executorWithLimits(t, t.TempDir(), limits))
	leader := readMember(t, env, replica)

	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	blobs, err := files.OpenStore(t.TempDir(), 0)
	must(t, err)
	const state = "accepted checkpoint bytes"
	refState := contract.FileRef{SHA256: contract.VersionOf([]byte(state)).Digest, SizeBytes: int64(len(state))}
	must(t, blobs.Put(ctx, strings.NewReader(state), refState))
	publish := func(cp contract.FileCheckpoint) {
		t.Helper()
		receipt, _, err := workerCommand(t, replica, command.PublishCheckpoint, contract.CheckpointPublication{
			Ref: grant, Machine: "publisher", Session: "session", Marker: ref(2), Checkpoint: cp,
		}, 2)
		must(t, err)
		var ack contract.CheckpointAck
		must(t, json.Unmarshal(receipt.Result, &ack))
		if !ack.Accepted || ack.Generation != cp.Generation {
			t.Fatalf("checkpoint acknowledgement %+v", ack)
		}
	}
	publish(contract.FileCheckpoint{Generation: 1, Files: contract.FileManifest{"generation-1/state": refState}})
	started, resume := make(chan struct{}), make(chan struct{})
	source := &blockedCheckpointCopy{Blobs: blobs, started: started, resume: resume}
	nas := t.TempDir()
	mirror := files.NewMirror(source, nas, contract.SystemClock{}, nil)
	done := make(chan error, 1)
	go func() { done <- mirror.Run(ctx, leader) }()
	defer func() {
		cancel()
		must(t, <-done)
	}()
	select {
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	case <-started:
	}
	// Hold the copy across the subscription lifetime, then publish while
	// the mirror still can't receive the event.
	time.Sleep(memberTestReadLifetime)
	next := contract.FileCheckpoint{Generation: 2, Files: contract.FileManifest{"generation-2/state": refState}}
	publish(next)
	// Let the event pin expire too while its send is blocked by the copy.
	time.Sleep(memberTestReadLifetime)
	close(resume)
	waitForMirroredCheckpoint(t, ctx, mirror, filepath.Join(nas, "checkpoints", grant.Job), next)
}

func testMemberCheckpointMirror(t *testing.T, ctx context.Context, leader *Member, blobs contract.Blobs, id string, cp contract.FileCheckpoint) {
	t.Helper()
	for _, name := range []string{"missing", "empty marker with same-length damaged payload"} {
		t.Run("checkpoint mirror "+name, func(t *testing.T) {
			nas := t.TempDir()
			dir := filepath.Join(nas, "checkpoints", id)
			marker := filepath.Join(dir, "checkpoint.json")
			if name != "missing" {
				must(t, os.MkdirAll(dir, 0700))
				data, err := json.Marshal(contract.FileCheckpoint{Generation: cp.Generation})
				must(t, err)
				must(t, os.WriteFile(marker, data, 0600))
				for name, ref := range cp.Files {
					path := filepath.Join(dir, name)
					must(t, os.MkdirAll(filepath.Dir(path), 0700))
					must(t, os.WriteFile(path, make([]byte, ref.SizeBytes), 0600))
				}
			}
			mirror := files.NewMirror(blobs, nas, contract.SystemClock{}, nil)
			ctx, cancel := context.WithCancel(ctx)
			done := make(chan error, 1)
			go func() { done <- mirror.Run(ctx, leader) }()
			defer func() {
				cancel()
				must(t, <-done)
			}()
			waitForMirroredCheckpoint(t, ctx, mirror, dir, cp)
		})
	}
}

func waitForMirroredCheckpoint(t *testing.T, ctx context.Context, mirror *files.Mirror, dir string, cp contract.FileCheckpoint) {
	t.Helper()
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	marker := filepath.Join(dir, "checkpoint.json")
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			t.Fatal("accepted checkpoint was not mirrored")
		case <-ticker.C:
			if alerts := mirror.Alerts(time.Now()); len(alerts) != 0 {
				t.Fatalf("mirror failed: %+v", alerts)
			}
			data, err := os.ReadFile(marker)
			if os.IsNotExist(err) {
				continue
			}
			must(t, err)
			var got contract.FileCheckpoint
			must(t, json.Unmarshal(data, &got))
			if got.Generation != cp.Generation || !maps.Equal(got.Files, cp.Files) {
				continue
			}
			for name, ref := range cp.Files {
				data, err := os.ReadFile(filepath.Join(dir, name))
				must(t, err)
				if contract.VersionOf(data).Digest != ref.SHA256 {
					t.Fatalf("mirrored bytes for %s do not match", name)
				}
			}
			return
		}
	}
}

func testMemberDelivery(t *testing.T, ctx context.Context, m *Member, id string) {
	t.Helper()
	now := m.clock.Now()
	heads, _, _, err := m.SubmissionHeads(ctx, now)
	must(t, err)
	if len(heads) != 1 {
		t.Fatalf("submission heads %d", len(heads))
	}
	head := heads[0]
	result := contract.WebhookOutcome{Fence: head.Outcome.Fence, Error: "receiver_http_503"}
	must(t, m.RecordSubmissionDelivery(ctx, head.Payload.ID, result))
	must(t, m.RecordSubmissionDelivery(ctx, head.Payload.ID, result))
	heads, _, _, err = m.SubmissionHeads(ctx, now.Add(time.Hour))
	must(t, err)
	if len(heads) != 1 || heads[0].Outcome.Failures != 1 {
		t.Fatal("delivery retried twice")
	}
	result = contract.WebhookOutcome{Fence: heads[0].Outcome.Fence, Delivered: true}
	must(t, m.RecordSubmissionDelivery(ctx, head.Payload.ID, result))
	_, err = m.Cancel(ctx, id)
	must(t, err)
	completions, _, err := m.CompletionHeads(ctx, m.clock.Now())
	must(t, err)
	if len(completions) != 1 || completions[0].Payload.JobID != id {
		t.Fatal("completion head missing")
	}
	result = contract.WebhookOutcome{Fence: completions[0].Outcome.Fence, Delivered: true}
	must(t, m.SetReceiver(ctx, "p", "done", contract.Receiver{URL: "https://example.invalid/replaced"}))
	must(t, m.RecordCompletionDelivery(ctx, id, result))
	completions, _, err = m.CompletionHeads(ctx, m.clock.Now())
	must(t, err)
	if len(completions) != 1 {
		t.Fatal("late outcome settled a replacement")
	}
	result.Fence = completions[0].Outcome.Fence
	must(t, m.RecordCompletionDelivery(ctx, id, result))
	completions, _, err = m.CompletionHeads(ctx, m.clock.Now())
	must(t, err)
	if len(completions) != 0 {
		t.Fatal("completion remained due")
	}
}
