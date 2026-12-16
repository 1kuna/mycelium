//go:build darwin || linux

package dev

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"io"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"testing"
	"time"

	"mycelium/v7/api"
	"mycelium/v7/client"
	"mycelium/v7/contract"
	"mycelium/v7/files"
	"mycelium/v7/internal/paged"
	"mycelium/v7/store"
)

func TestTerminalBackupRestoreDuringCheckins(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	require := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	const jobID = "1234567890123456"
	const generation = "backup-fixture"
	at := time.Now().UTC().Truncate(time.Second)
	base, recovery := t.TempDir(), t.TempDir()
	member, recoveredMember := filepath.Join(base, "member"), filepath.Join(recovery, "member")
	projection := filepath.Join(member, "projection")
	require(os.MkdirAll(projection, 0700))
	require(os.Mkdir(recoveredMember, 0700))
	cluster := [16]byte{42}
	limits := paged.Limits{DiskBytes: 512 << 20, SnapshotBytes: 128 << 20, PinnedBytes: 128 << 20, Lifetime: time.Minute}
	seed, err := paged.Open(projection, cluster, limits)
	require(err)
	require(seed.Update(ctx, seed.Current(), paged.Position{Index: 1, Term: 1}, func(b *paged.Batch) error { return nil }))
	origin := seed.Current()
	require(seed.RetireWriter(ctx, origin))
	require(seed.Close())
	writer, err := store.OpenPagedStandalone(ctx, projection, limits, origin, paged.Format)
	require(err)
	attempt := store.PagedAttempt{Attempt: store.Attempt{
		Ref: contract.AttemptRef{Job: jobID, Attempt: 1}, Machine: "former-worker", Session: "finished",
		GrantedAt: at, StartedAt: &at, EndedAt: &at, Released: true,
	}}
	fill := make([]byte, paged.PageSize)
	require(writer.Write(ctx, at.UnixNano(), func(tx *store.PagedTx) error {
		job := &store.PagedJob{Job: store.Job{ID: jobID, State: contract.StateSucceeded, Queued: at,
			FinishedAt: &at, Attempt: 1, Starts: 1, Revision: 2, Spec: contract.Spec{Project: "backup-test"}}}
		if err := tx.PutJob(job); err != nil {
			return err
		}
		if err := tx.PutAttempt(&attempt); err != nil {
			return err
		}
		if err := tx.Ledger(job, contract.LedgerEntry{At: at, Attempt: 1, Kind: "completed", State: string(job.State)}, 0); err != nil {
			return err
		}
		for i := range 384 {
			fill[0], fill[1] = byte(i), byte(i>>8)
			if err := tx.Batch().Put(paged.Key{Space: paged.Fact, Owner: uint64(i + 1)}, 0, int64(len(fill)), bytes.NewReader(fill)); err != nil {
				return err
			}
		}
		return nil
	}))
	require(writer.Write(ctx, at.UnixNano(), func(tx *store.PagedTx) error {
		for i := range 256 {
			if err := tx.Batch().Delete(paged.Key{Space: paged.Fact, Owner: uint64(i + 1)}); err != nil {
				return err
			}
		}
		return nil
	}))
	require(writer.Close())
	pub, sign, err := ed25519.GenerateKey(rand.Reader)
	require(err)
	clusterName := hex.EncodeToString(cluster[:])
	g := contract.TerminalGeneration{Cluster: clusterName, Generation: generation, Term: origin.Term, Index: origin.Index, Sequence: origin.Sequence, Root: origin.Digest}
	cfg := memberConfig{StoreMember: 1, SealKey: pub, Seed: origin, Limits: limits, Identity: store.ReplicaID{Cluster: clusterName, Member: 1, Generation: generation}}
	record := returnRecord{Root: origin, Seal: contract.TerminalSeal{TerminalGeneration: g, Signature: ed25519.Sign(sign, g.SigningBytes())}}
	for _, dir := range []string{member, recoveredMember} {
		require(saveDecision(filepath.Join(dir, "member.json"), cfg))
		require(saveDecision(filepath.Join(dir, "retired.json"), record))
	}

	config := func(dir string) QueueConfig {
		return QueueConfig{DB: filepath.Join(dir, "queue.db"), Clock: contract.SystemClock{}, API: api.Options{Token: "test"}}
	}
	n, err := NewQueue(config(base))
	require(err)
	defer func() {
		if n != nil {
			require(n.Close())
		}
	}()
	sourceImage := filepath.Join(projection, "projection.db")
	before, err := os.Stat(sourceImage)
	require(err)
	wantJob, err := n.Queue.Job(ctx, jobID)
	require(err)
	wantLedger, err := n.Queue.Ledger(ctx, jobID, 0, -1, 10)
	require(err)
	if wantJob.State != contract.StateSucceeded || !slices.ContainsFunc(wantLedger.Entries, func(entry contract.LedgerEntry) bool { return entry.Kind == "completed" && entry.Attempt == 1 }) {
		t.Fatalf("restore fixture lacks the completed job and ledger entry: %s %+v", wantJob.State, wantLedger.Entries)
	}

	service := httptest.NewServer(n.Handler)
	defer service.Close()
	worker, err := client.New(client.Config{Queue: service.URL, Token: "test"})
	require(err)
	inv := contract.Inventory{Kind: contract.MachineKind{OS: "linux", Arch: "amd64", Platforms: []string{"cpu"}}, LogicalCPUs: 4, RAMBytes: 8 << 30, Fingerprint: "backup-fixture"}
	report := contract.Checkin{Machine: "worker", Session: "new", Ledger: "ledger", LedgerComplete: true, TerminalGeneration: generation,
		Round: 1, Inventory: &inv, Sample: contract.Sample{At: at, FreeCPUs: 4, Pools: []contract.Pool{{Name: "ram", CapacityBytes: inv.RAMBytes, FreeBytes: inv.RAMBytes}}}}
	_, err = worker.Checkin(ctx, report)
	require(err)
	report.Inventory = nil
	checkin := func() time.Duration {
		t.Helper()
		report.Round++
		report.Sample.At = time.Now()
		start := time.Now()
		reply, err := worker.Checkin(ctx, report)
		require(err)
		if reply.Binding == nil || reply.Binding.Round != report.Round {
			t.Fatal("check-in returned the wrong round")
		}
		return time.Since(start)
	}

	dir, err := os.OpenRoot(t.TempDir())
	require(err)
	defer dir.Close()
	n.backup.budget = files.NewNASCopyBudget(8<<20, n.cfg.Clock)
	done := make(chan error, 1)
	go func() {
		defer close(done)
		done <- n.backup.publish(ctx, dir, func() error { return nil })
	}()
	defer func() {
		cancel()
		for range done {
		}
	}()
	var samples []time.Duration
	for range 100 {
		elapsed := checkin()
		state := n.backup.health().State
		if state == "copying" || state == "verifying" {
			samples = append(samples, elapsed)
		}
	}
	require(<-done)
	checkinLatency(t, "backup", samples)
	published := n.backup.health()
	if published.State != "ready" || published.SnapshotAt.IsZero() || published.Sequence >= n.data.Current().Sequence {
		t.Fatalf("backup did not publish an older committed pin while writes advanced: %+v", published)
	}
	var health contract.HealthReport
	require(worker.Call(ctx, "GET", "/api/health", nil, &health))
	if health.QueueBackup == nil || *health.QueueBackup != published {
		t.Fatalf("backup age missing from health: %+v", health.QueueBackup)
	}

	backup := filepath.Join(dir.Name(), backupName)
	info, err := os.Stat(backup)
	require(err)
	failed := errors.New("mount detached before publication")
	n.backup.budget = nil
	if err := n.backup.publish(ctx, dir, func() error { return failed }); !errors.Is(err, failed) {
		t.Fatalf("backup publication escaped the mount check: %v", err)
	}
	kept, err := os.Stat(backup)
	require(err)
	if !os.SameFile(info, kept) {
		t.Fatal("failure replaced the previously durable backup")
	}

	payload, err := os.ReadFile(backup)
	require(err)
	damaged := filepath.Join(recovery, "damaged.bin")
	payload[len(payload)-1] ^= 1
	require(os.WriteFile(damaged, payload, 0600))
	if err := RestoreQueueBackup(ctx, damaged, recoveredMember, io.Discard); !errors.Is(err, paged.ErrCorrupt) {
		t.Fatalf("altered image was accepted: %v", err)
	}
	staging := make(chan error, 1)
	go func() {
		defer close(staging)
		staging <- RestoreQueueBackup(ctx, backup, recoveredMember, io.Discard)
	}()
	defer func() {
		cancel()
		<-staging
	}()
	samples = nil
	for {
		select {
		case err := <-staging:
			require(err)
			goto ready
		default:
			samples = append(samples, checkin())
		}
	}
ready:
	checkinLatency(t, "compact preparation", samples)
	recovered, err := NewQueue(config(recovery))
	require(err)
	defer func() {
		if recovered != nil {
			require(recovered.Close())
		}
	}()
	after, err := os.Stat(filepath.Join(recoveredMember, "projection", "projection.db"))
	require(err)
	t.Logf("source file=%d bytes backup=%d bytes rebuilt file=%d bytes", before.Size(), info.Size(), after.Size())
	if after.Size() >= before.Size()/2 {
		t.Fatal("rebuild carried free pages from the original projection")
	}
	gotJob, err := recovered.Queue.Job(ctx, jobID)
	require(err)
	gotLedger, err := recovered.Queue.Ledger(ctx, jobID, 0, -1, 10)
	require(err)
	if !reflect.DeepEqual(wantJob, gotJob) || !reflect.DeepEqual(wantLedger, gotLedger) {
		t.Fatal("restored job or ledger differed")
	}
	loadAttempt := func(s *paged.Store) []byte {
		t.Helper()
		var raw bytes.Buffer
		require(s.Read(ctx, func(v *paged.View) error {
			found, err := store.PagedGet(v, store.Attempts, store.AttemptID(attempt.Ref), &raw)
			if err == nil && !found {
				t.Error("attempt missing")
			}
			return err
		}))
		return raw.Bytes()
	}
	if !bytes.Equal(loadAttempt(n.data), loadAttempt(recovered.data)) {
		t.Fatal("restored attempt differed")
	}
	require(recovered.data.Read(ctx, func(v *paged.View) error { return v.Verify() }))
	require(recovered.Close())
	recovered = nil
	if err := CompactQueue(ctx, member, recoveredMember, time.Second, io.Discard); err == nil {
		t.Fatal("compaction displaced a serving owner")
	}
	require(n.Queue.SetSetting(ctx, "after-backup", []byte("true")))
	wantRoot := n.data.Current()
	service.Close()
	start := time.Now()
	require(n.Close())
	n = nil
	budget, stop := context.WithCancel(ctx)
	stop()
	if err := CompactQueue(budget, member, recoveredMember, time.Second, io.Discard); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled compaction swapped the projection: %v", err)
	}
	swapStart := time.Now()
	require(CompactQueue(ctx, member, recoveredMember, time.Second, io.Discard))
	swapTime := time.Since(swapStart)
	compacted, err := os.Stat(sourceImage)
	require(err)
	if compacted.Size() >= before.Size()/2 {
		t.Fatal("catch-up reintroduced the size of the original projection")
	}
	if err := CompactQueue(ctx, member, recoveredMember, time.Second, io.Discard); err == nil {
		t.Fatal("compaction retry exchanged the discarded directory back")
	}
	n, err = NewQueue(config(base))
	require(err)
	t.Logf("compact catch-up and exchange=%s close through reopen=%s", swapTime, time.Since(start))
	if time.Since(start) >= time.Second || n.data.Current() != wantRoot {
		t.Fatalf("compaction restart exceeded the guard or changed its root: %+v", n.data.Current())
	}
	setting, err := n.Queue.Setting(ctx, "after-backup")
	require(err)
	if string(setting) != "true" {
		t.Fatal("compaction lost a post-backup write")
	}
	require(n.data.Read(ctx, func(v *paged.View) error { return v.Verify() }))
	report.Round++
	reply, err := n.Queue.Checkin(ctx, report)
	require(err)
	if reply.Binding == nil || reply.Binding.Round != report.Round {
		t.Fatal("compacted queue did not process a new check-in")
	}
}

func checkinLatency(t *testing.T, phase string, samples []time.Duration) {
	t.Helper()
	if len(samples) < 10 {
		t.Fatalf("only %d check-ins overlapped %s", len(samples), phase)
	}
	slices.Sort(samples)
	p99, max := samples[(len(samples)*99+99)/100-1], samples[len(samples)-1]
	t.Logf("%s check-ins n=%d p99=%s max=%s", phase, len(samples), p99, max)
	if p99 >= 250*time.Millisecond || max >= time.Second {
		t.Fatalf("%s exceeded the check-in latency guard", phase)
	}
}
