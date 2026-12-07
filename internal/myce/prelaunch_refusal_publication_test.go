package myce

import (
	"context"
	"errors"
	"os"
	"testing"
	"time"
)

// #2685: a migrated local_files job (implicit legacy layout, stored inputs and
// declared outputs) refused by preflight memory admission never prepared its
// attempt checkpoint folder. Its result must still reach the queue, which
// requeues it as waiting for memory with its identity and checkpoint intact.
// file_store is the same refusal before migration to local_files, when the
// queue keeps legacy checkpoints in its file store.
func TestPrelaunchMemoryRefusalPublishesWithoutCheckpointFolder(t *testing.T) {
	for _, path := range []string{"in_process", "custodian", "restart", "file_store"} {
		t.Run(path, func(t *testing.T) {
			q, clock := fixture(t)
			client := retentionClient(t, q)
			_, input := retentionUpload(t, client, "fixture input")
			_, saved := retentionUpload(t, client, `{"myce_checkpoint":{"generation":5}}`)
			w := recoveryWorker(t)
			w.Clock, w.control, w.Client = clock, &processControl{clock: clock}, client
			w.Machine.Capabilities = append(w.Machine.Capabilities, checkpointMigrationCapability, (&Spec{CheckpointPolicy: "local_files"}).checkpointProtocol())
			// 118.259 GiB available against a 112.713 GiB launch and a
			// 5.553 GiB keep: short by 0.007 GiB, as on the fleet.
			w.HostMemorySource = func(context.Context) (float64, error) { return 118.259, nil }
			root, err := w.openStore()
			if err != nil {
				t.Fatal(err)
			}
			defer func() { root.close() }()
			if err := w.initInventory(context.Background(), root); err != nil {
				t.Fatal(err)
			}
			s := spec("experiment")
			s.SubmissionKey = "prelaunch-refusal-fixture"
			s.Files = FileManifest{"source.txt": input}
			s.Outputs = map[string]string{"result.txt": "results"}
			check(t, q, w.Machine, nil)
			submitted := submit(t, q, s)
			selected := FileCheckpoint{Generation: 5, Files: FileManifest{"generation-5/legacy/checkpoint.json": saved}}
			if err := q.update(func() error {
				j := q.touchJob(submitted.ID)
				j.FileTransport = true
				if path != "file_store" {
					j.Spec.CheckpointPolicy, j.LegacyCheckpointLayout = "local_files", implicitCheckpointLayout
				}
				j.FileCheckpoints = map[int]FileCheckpoint{1: selected}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			assigned := check(t, q, w.Machine, nil).Job
			if assigned == nil || assigned.ID != submitted.ID || !assigned.FileTransport || !assigned.storedFileResults() ||
				(assigned.LegacyCheckpointLayout == implicitCheckpointLayout) == (path == "file_store") {
				t.Fatalf("missing file-backed assignment: %+v", assigned)
			}
			assigned.Memory = &MemoryPools{RAM: memoryPoolEstimate{TypicalGB: 112.713}, KeepGB: 5.553}
			store, err := newAttemptStore(root, *assigned)
			if err != nil {
				t.Fatal(err)
			}
			if path != "in_process" {
				// The refusal is decided and saved before any supervisor runs:
				// by the detached custodian, or by a worker that then restarted.
				_, startErr := w.startAssignedAttempt(t.Context(), store, *assigned)
				r := custodianStartFailure(store, *assigned, startErr, func() {})
				if r == nil {
					t.Fatalf("preflight admission did not refuse: %v", startErr)
				}
				store.state.Result = r
				if path == "custodian" {
					store.state.Custodian = ID()
				}
				if err := store.save(); err != nil {
					t.Fatal(err)
				}
			}
			if path == "restart" {
				root.state.Session = assigned.Session
				if err := root.save(); err != nil {
					t.Fatal(err)
				}
				root.close()
				if root, err = w.openStore(); err != nil {
					t.Fatal(err)
				}
				stores, err := root.attemptStores(w.Machine.ID)
				if err != nil || len(stores) != 1 || stores[0].state.Result == nil {
					t.Fatalf("restarted worker lost the saved refusal: %d %v", len(stores), err)
				}
				store = stores[0]
			}
			if _, err := os.Stat(attemptCheckpoint(*assigned)); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("refusal must precede checkpoint preparation: %v", err)
			}

			ctx, cancel := context.WithCancel(context.Background())
			a := &attemptSupervisor{store: store, job: *assigned, worker: w, connected: true, wake: make(chan struct{}, 1), done: make(chan struct{})}
			go a.run(ctx)
			defer func() {
				cancel()
				<-a.done
			}()
			// The unfixed worker retried checkpoint publication forever (not_found).
			for deadline := time.Now().Add(15 * time.Second); ; {
				select {
				case <-a.done:
				default:
					if time.Now().Before(deadline) {
						clock.Advance(time.Second) // Publication retries are paced by the injected clock.
						time.Sleep(time.Millisecond)
						continue
					}
					cancel()
					<-a.done
					t.Fatalf("refused attempt never published: %s", store.fileError)
				}
				break
			}
			_, _, finished, err := a.snapshot()
			if err != nil || !finished || store.state.Job != nil || store.state.Result != nil {
				t.Fatalf("worker retained custody: finished=%t err=%v", finished, err)
			}
			q.mu.Lock()
			defer q.mu.Unlock()
			got := q.s.Jobs[submitted.ID]
			if got.State != "queued" || got.Reason != memoryWaitReason || got.AdmissionRequeues != 1 || got.StartedAt != nil ||
				got.Spec.SubmissionKey != s.SubmissionKey || got.Attempt != assigned.Attempt {
				t.Fatalf("refusal was not requeued as waiting for memory: state=%s reason=%q requeues=%d attempt=%d key=%q", got.State, got.Reason, got.AdmissionRequeues, got.Attempt, got.Spec.SubmissionKey)
			}
			if best := bestFileCheckpoint(got); best == nil || best.Generation != selected.Generation {
				t.Fatalf("selected checkpoint generation changed: %+v", best)
			}
			for _, c := range got.Copies {
				if !c.ReleaseConfirmed {
					t.Fatalf("host was not released: %+v", got.Copies)
				}
			}
		})
	}
}
