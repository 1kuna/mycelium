package core

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"mycelium/v7/client"
	"net"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"mycelium/v7/api"
	"mycelium/v7/contract"
	"mycelium/v7/install"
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
	request := contract.SubmitRequest{Spec: spec("admit")}
	request.Spec.SubmissionKey = "retry"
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
		} else if admitted.ID != submitted {
			t.Fatal("keyed retry created another job")
		}
		if round == 1 {
			must(t, leader.SetSetting(ctx, "change", []byte("true")))
			must(t, leader.FileStored(ctx, ref(1)))
			ack, err := leader.PublishCheckpoint(ctx, contract.CheckpointPublication{
				Ref: grant, Machine: completion.Machine, Session: completion.Session, Marker: ref(2),
				Checkpoint: contract.FileCheckpoint{Generation: 1, Files: contract.FileManifest{"state": ref(1)}},
			})
			must(t, err)
			if !ack.Accepted || ack.Generation != 1 {
				t.Fatalf("checkpoint acknowledgement %+v", ack)
			}
		}
		must(t, leader.Complete(ctx, completion))
		done, err := leader.Job(ctx, grant.Job[:len(grant.Job)-1])
		must(t, err)
		if done.ID != grant.Job || done.State != contract.StateSucceeded || done.Progress != 1 {
			t.Fatalf("completed job %s state %s progress %d", done.ID, done.State, done.Progress)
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
			case e, ok := <-stream:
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
		previous = term
		must(t, leader.Close())
	}
}
