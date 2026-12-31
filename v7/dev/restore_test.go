//go:build darwin || linux

package dev

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"math/rand/v2"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"mycelium/v7/api"
	"mycelium/v7/client"
	"mycelium/v7/contract"
	"mycelium/v7/core"
	"mycelium/v7/files"
)

// laterClock is the system clock, moved ahead to reach retention.
type laterClock struct{ ahead atomic.Int64 }

func (c *laterClock) Now() time.Time { return time.Now().Add(time.Duration(c.ahead.Load())) }
func (c *laterClock) After(d time.Duration) <-chan time.Time {
	return time.After(d)
}

// The queue's disk is lost. The hourly database backup and the NAS folder
// are all that is left: a job resumes from its checkpoint, every accepted
// file reads back, and files stored after the backup are neither lost nor
// kept forever. MYCE_TEST_RESTORE_MIB sets the checkpoint's size, and the
// other files and the database grow with it.
func TestQueueDiskLossRestoresFromBackupAndNAS(t *testing.T) {
	mibs := 4
	if v := os.Getenv("MYCE_TEST_RESTORE_MIB"); v != "" {
		var err error
		if mibs, err = strconv.Atoi(v); err != nil {
			t.Fatal(err)
		}
	}
	ctx := t.Context()
	require := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	base, recovery := t.TempDir(), t.TempDir()
	share, scratch := t.TempDir(), t.TempDir()
	clock := &laterClock{}
	var pauseCopies atomic.Bool
	open := func(dir string) (*QueueNode, *client.Client, func()) {
		t.Helper()
		n, err := NewQueue(QueueConfig{DB: filepath.Join(dir, "queue.db"), Clock: clock, API: api.Options{Token: "t"}, Retention: core.DefaultFileRetention})
		require(err)
		// A mount needs its own device, so the share is attached by hand.
		n.cold = n.store.WithColdTier(share, "", 1, n.Queue, clock, nil)
		n.secondCopies = func(ctx context.Context) { n.cold.Run(ctx, pauseCopies.Load) }
		run, stop := context.WithCancel(ctx)
		done := make(chan error, 1)
		go func() { done <- n.Run(run) }()
		srv := httptest.NewServer(n.HandlerWith(api.Options{Token: "t"}))
		c, err := client.New(client.Config{Queue: srv.URL, Token: "t"})
		require(err)
		return n, c, func() {
			stop()
			<-done
			srv.Close()
			require(n.Close())
		}
	}
	put := func(c *client.Client, name string, size int) contract.FileRef {
		t.Helper()
		path := filepath.Join(scratch, name)
		f, err := os.Create(path)
		require(err)
		_, err = io.CopyN(f, rand.NewChaCha8([32]byte([]byte(name + string(make([]byte, 32)))[:32])), int64(size))
		require(err)
		require(f.Close())
		ref, err := c.PutPath(ctx, path)
		require(err)
		require(os.Remove(path))
		return ref
	}
	get := func(c *client.Client, ref contract.FileRef) error {
		path := filepath.Join(scratch, "got")
		defer os.Remove(path)
		return c.Get(ctx, ref, path) // checks size and digest
	}
	until := func(what string, cond func() bool) {
		t.Helper()
		for end := time.Now().Add(2 * time.Minute); !cond(); time.Sleep(20 * time.Millisecond) {
			if time.Now().After(end) {
				t.Fatalf("timed out waiting for %s", what)
			}
		}
	}
	allCopied := func(n *QueueNode, files int) func() bool {
		return func() bool {
			h := n.cold.Health()
			return h.Counts != nil && h.Counts.Files >= files && h.Counts.OneCopy == 0 && h.Counts.Unindexed == 0
		}
	}

	n, c, stop := open(base)
	// The database grows with the files.
	for i := range 4 * mibs {
		noise := make([]byte, 6<<10)
		_, err := rand.NewChaCha8([32]byte{byte(i), byte(i >> 8)}).Read(noise)
		require(err)
		value, err := json.Marshal(noise)
		require(err)
		require(n.Queue.SetSetting(ctx, "fill"+strconv.Itoa(i), value))
	}
	w := &restoreWorker{t: t, clock: clock, session: "before"}
	input := put(c, "input", mibs<<18)
	job, err := c.Submit(ctx, contract.Spec{Name: "train", Project: "p", Run: contract.RunSpec{Command: []string{"train"}},
		Files: contract.FileManifest{"in": input}, Resumable: true, CheckpointPolicy: "local_files",
		Needs: contract.ResourceNeeds{Platform: contract.Platform{Required: []string{"cpu"}}}}, "")
	require(err)
	first := w.start(c, job.ID)
	if first.Resume != nil {
		t.Fatalf("the first attempt resumed from %+v", first.Resume)
	}
	silence := w.keepContact(c, first.Ref)
	defer silence()
	save := func(gen int64) contract.FileCheckpoint {
		t.Helper()
		name := "generation-" + strconv.FormatInt(gen, 10)
		cp := contract.FileCheckpoint{Generation: gen, Files: contract.FileManifest{name + "/state": put(c, name, mibs<<20)}}
		ack, err := c.PublishCheckpoint(ctx, contract.CheckpointPublication{Ref: first.Ref, Machine: "worker", Session: w.session,
			Checkpoint: cp, SaveSeconds: 1, Marker: put(c, name+"-marker", 100)})
		require(err)
		if !ack.Accepted {
			t.Fatalf("checkpoint %d: %+v", gen, ack)
		}
		return cp
	}
	saved := save(1)
	result := put(c, "result", mibs<<19)
	until("every file's second copy", allCopied(n, 4))

	dir, err := os.OpenRoot(share)
	require(err)
	defer dir.Close()
	at := time.Now()
	require(n.backup.publish(ctx, dir, func() error { return nil }))
	info, err := os.Stat(filepath.Join(share, backupName))
	require(err)
	t.Logf("backup: %d MiB in %v", info.Size()>>20, time.Since(at).Round(time.Millisecond))

	// The hour the backup misses.
	later := save(2)
	late := put(c, "stored after the backup", mibs<<19)
	until("the last hour's second copies", allCopied(n, 7))
	pauseCopies.Store(true)
	newest := save(3)
	newestRef := newest.Files["generation-3/state"]
	_, err = os.Stat(filepath.Join(share, "blobs", newestRef.SHA256[:2], newestRef.SHA256))
	if !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("the newest save should be on the queue disk only: %v", err)
	}
	clock.ahead.Store(int64(4 * time.Hour))
	require(files.Sweep(ctx, n.Queue, n.Blobs, core.DefaultFileRetention, clock.Now()))
	require(get(c, saved.Files["generation-1/state"])) // the late backup still names it
	silence()
	stop()
	require(os.RemoveAll(base))
	pauseCopies.Store(false)

	at = time.Now()
	require(RestoreQueueBackup(ctx, filepath.Join(share, backupName), recovery, io.Discard))
	n, c, stop = open(recovery)
	defer func() { stop() }()
	w.previous, w.session = w.session, "after"
	second := w.start(c, job.ID)
	if r := second.Resume; second.Ref.Attempt <= first.Ref.Attempt || r == nil || r.Generation != 1 ||
		r.Files["generation-1/state"] != saved.Files["generation-1/state"] {
		t.Fatalf("attempt %+v resumes from %+v", second.Ref, r)
	}
	for _, ref := range []contract.FileRef{input, saved.Files["generation-1/state"], result} {
		require(get(c, ref))
	}
	t.Logf("restored, granted and read %d MiB from the share in %v", (input.SizeBytes+result.SizeBytes)>>20+int64(mibs), time.Since(at).Round(time.Millisecond))

	unnamed := []contract.FileRef{late, later.Files["generation-2/state"]}
	until("rows for the files stored after the backup, and a check of the others", func() bool {
		h := n.cold.Health()
		return h.Counts != nil && h.Counts.Files == 7 && h.Counts.Unindexed == 0 && h.Counts.Unchecked == 0
	})
	for _, ref := range unnamed {
		require(get(c, ref))
	}
	// Files get their rows before the others are read back, and a copy counts
	// only once it was. None may stay unchecked.
	until("every copy on the share to be read back", func() bool { return n.cold.Health().Counts.Unchecked == 0 })
	if h := n.cold.Health(); h.Counts.NoCopy != 0 || h.Counts.NASOnly != 7 {
		t.Fatalf("health after the restore: %+v", h.Counts)
	}

	clock.ahead.Add(int64(core.DefaultFileRetention + time.Hour))
	require(files.Sweep(ctx, n.Queue, n.Blobs, core.DefaultFileRetention, clock.Now()))
	until("retention of files no job names", func() bool {
		return !slices.ContainsFunc(unnamed, func(ref contract.FileRef) bool {
			_, err := os.Stat(filepath.Join(share, "blobs", ref.SHA256[:2], ref.SHA256))
			return err == nil
		})
	})
	require(get(c, saved.Files["generation-1/state"])) // the live job still needs it
}

func TestReplacedCheckpointSweepsAcrossNASOutage(t *testing.T) {
	ctx, stop := context.WithCancel(t.Context())
	require := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	clock := &laterClock{}
	base := t.TempDir()
	n, err := NewQueue(QueueConfig{DB: filepath.Join(base, "queue.db"), Clock: clock, Retention: core.DefaultFileRetention})
	require(err)
	share := filepath.Join(t.TempDir(), "share")
	require(os.Mkdir(share, 0700))
	n.cold = n.store.WithColdTier(share, "", 1, n.Queue, clock, nil)
	n.secondCopies = func(ctx context.Context) { n.cold.Run(ctx, func() bool { return false }) }
	done := make(chan error, 1)
	go func() { done <- n.Run(ctx) }()
	defer func() {
		stop()
		require(<-done)
		require(n.Close())
	}()
	srv := httptest.NewServer(n.HandlerWith(api.Options{Token: "fixture"}))
	defer srv.Close()
	c, err := client.New(client.Config{Queue: srv.URL, Token: "fixture"})
	require(err)
	job, err := c.Submit(ctx, contract.Spec{Name: "train", Project: "p",
		Run: contract.RunSpec{Command: []string{"train"}}, Resumable: true, CheckpointPolicy: "local_files"}, "")
	require(err)
	w := &restoreWorker{t: t, clock: clock, session: "first"}
	first := w.start(c, job.ID)
	scratch := t.TempDir()
	save := func(gen int64, contents string) contract.FileRef {
		t.Helper()
		name := "generation-" + strconv.FormatInt(gen, 10) + "/state"
		path := filepath.Join(scratch, "upload")
		require(os.WriteFile(path, []byte(contents), 0600))
		ref, err := c.PutPath(ctx, path)
		require(err)
		require(os.WriteFile(path, []byte(name), 0600))
		marker, err := c.PutPath(ctx, path)
		require(err)
		ack, err := c.PublishCheckpoint(ctx, contract.CheckpointPublication{Ref: first.Ref, Machine: "worker", Session: w.session,
			Checkpoint: contract.FileCheckpoint{Generation: gen, Files: contract.FileManifest{name: ref}}, Marker: marker})
		require(err)
		if !ack.Accepted {
			t.Fatalf("save %d was not accepted: %+v", gen, ack)
		}
		return ref
	}
	old, latest := save(1, "previous"), save(2, "latest")
	blob := filepath.Join("blobs", old.SHA256[:2], old.SHA256)
	nasPath := filepath.Join(share, blob)
	for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(20 * time.Millisecond) {
		if _, err := os.Stat(nasPath); err == nil {
			break
		} else if time.Now().After(deadline) {
			t.Fatalf("old checkpoint did not reach the share: %v", err)
		}
	}
	_, err = os.Stat(filepath.Join(base, blob))
	require(err)
	require(os.Rename(share, share+".offline"))
	clock.ahead.Store(int64(3*time.Hour + time.Minute))
	if err := files.Sweep(ctx, n.Queue, n.Blobs, core.DefaultFileRetention, clock.Now()); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected a failed NAS unlink: %v", err)
	}
	if _, found, err := n.Queue.IndexedFile(old.SHA256); err != nil || !found {
		t.Fatalf("the NAS unlink must stay pending: indexed=%v err=%v", found, err)
	}
	if _, err := os.Stat(filepath.Join(base, blob)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("the old local copy survived the sweep: %v", err)
	}
	missing := contract.Spec{Name: "late", Project: "p", Run: contract.RunSpec{Command: []string{"read"}},
		Files: contract.FileManifest{"earlier-weights": old}}
	if _, err := c.Submit(ctx, missing, ""); err == nil || !strings.Contains(err.Error(), "earlier-weights") {
		t.Fatalf("submission with an expired input: %v", err)
	}
	w.previous, w.session = w.session, "second"
	resume := w.start(c, job.ID)
	if resume.Resume == nil || resume.Resume.Generation != 2 || resume.Resume.Files["generation-2/state"] != latest {
		t.Fatalf("expected to resume from the newest generation: %+v", resume.Resume)
	}
	restored := t.TempDir()
	p := files.NewPublisher(c, c, "worker", w.session, restored, resume.Ref)
	require(p.Restore(ctx, resume))
	content, err := os.ReadFile(filepath.Join(restored, "generation-2", "state"))
	require(err)
	if string(content) != "latest" {
		t.Fatalf("restored %q", content)
	}
	require(os.Rename(share+".offline", share))
	require(files.Sweep(ctx, n.Queue, n.Blobs, core.DefaultFileRetention, clock.Now()))
	if _, err := os.Stat(nasPath); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("the old NAS copy survived retry: %v", err)
	}
}

// restoreWorker checks in as one machine and takes what it is granted.
type restoreWorker struct {
	t        *testing.T
	clock    contract.Clock
	session  string
	previous string
	sent     bool // its inventory, this session
}

func (w *restoreWorker) start(c *client.Client, job string) contract.Launch {
	w.t.Helper()
	w.sent = false
	for end := time.Now().Add(time.Minute); time.Now().Before(end); time.Sleep(50 * time.Millisecond) {
		for _, d := range w.checkin(c).Directives {
			if d.Ref.Job != job || d.Action != contract.ActStart {
				continue
			}
			began := w.clock.Now()
			w.checkin(c, contract.AttemptReport{Ref: d.Ref, Phase: contract.PhaseRunning, Started: true, StartedAt: &began})
			return *d.Launch
		}
	}
	j, err := c.Job(w.t.Context(), job, "")
	w.t.Fatalf("no start for %s: %+v %v", job, j.Reason, err)
	return contract.Launch{}
}

// keepContact checks in while the attempt runs, as a worker does. The queue
// takes a silent machine for lost, however slowly the disk stores its files.
func (w *restoreWorker) keepContact(c *client.Client, ref contract.AttemptRef) (stop func()) {
	ctx, cancel := context.WithCancel(w.t.Context())
	done := make(chan struct{})
	began := w.clock.Now()
	go func() {
		defer close(done)
		for {
			select {
			case <-ctx.Done():
				return
			case <-time.After(contract.IdlePeriod):
			}
			in := w.report(contract.AttemptReport{Ref: ref, Phase: contract.PhaseRunning, Started: true, StartedAt: &began})
			if _, err := c.Checkin(ctx, in); err != nil && ctx.Err() == nil && !unanswered(err) {
				w.t.Errorf("check-in: %v", err)
			}
		}
	}()
	return func() {
		cancel()
		<-done
	}
}

// unanswered reports a check-in the queue was too slow to answer. A worker
// follows it with another.
func unanswered(err error) bool {
	var api *contract.APIError
	return errors.As(err, &api) && api.Code == contract.CodeQueueStalled
}

func (w *restoreWorker) checkin(c *client.Client, held ...contract.AttemptReport) contract.CheckinReply {
	w.t.Helper()
	for {
		reply, err := c.Checkin(w.t.Context(), w.report(held...))
		if unanswered(err) {
			continue
		}
		if err != nil {
			w.t.Fatal(err)
		}
		w.sent = true
		return reply
	}
}

func (w *restoreWorker) report(held ...contract.AttemptReport) contract.Checkin {
	in := contract.Checkin{Machine: "worker", Session: w.session, PreviousSession: w.previous, Ledger: "ledger", LedgerComplete: true, Attempts: held,
		Sample: contract.Sample{At: w.clock.Now(), FreeCPUs: 16, Owner: contract.OwnerPresence{LendingOn: true, OnExternal: true, Cool: true},
			Disk:  []contract.DiskVolume{{ID: "root", Roots: []string{"/"}, TotalBytes: 1 << 42, FreeBytes: 1 << 41, RoomBytes: 1 << 40, LentBytes: 1 << 41}},
			Pools: []contract.Pool{{Name: "ram", CapacityBytes: 64 << 30, FreeBytes: 60 << 30}}}}
	if !w.sent {
		in.Inventory = &contract.Inventory{Kind: contract.MachineKind{OS: "linux", Arch: "amd64", Platforms: []string{"cpu"}, MemoryLayout: "discrete"},
			LogicalCPUs: 16, RAMBytes: 64 << 30, Fingerprint: "restore", Chassis: "server", Containment: "none", Role: "node"}
	}
	return in
}
