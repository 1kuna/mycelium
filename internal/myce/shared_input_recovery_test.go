package myce

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"
)

func TestLegacySharedInputEvictionRequiresVerifiedIndependentSource(t *testing.T) {
	q, clock := fixture(t)
	ctx := t.Context()
	nas := t.TempDir()
	root := t.TempDir()
	client := retentionClient(t, q)
	c := &SharedInputCache{
		cache:  EnvironmentCache{Root: root, Limit: 1 << 20, Clock: clock},
		Client: client, legacyRecoveryRoot: func() string { return nas },
	}
	writeLegacyEntry := func(input SharedInput, saved FileManifest) string {
		t.Helper()
		path, release, err := c.Acquire(ctx, input, nas)
		if err != nil {
			t.Fatal(err)
		}
		release()
		dir := filepath.Dir(path)
		if saved == nil {
			data, err := os.ReadFile(filepath.Join(dir, "ready.json"))
			if err != nil {
				t.Fatal(err)
			}
			var record sharedEntry
			if err := json.Unmarshal(data, &record); err != nil {
				t.Fatal(err)
			}
			saved = record.Files
		}
		if err := saveWorkerJSON(dir, "ready.json", sharedEntry{Files: saved}); err != nil {
			t.Fatal(err)
		}
		ready := filepath.Join(dir, "ready.json")
		if err := os.Chtimes(ready, clock.Now(), clock.Now()); err != nil {
			t.Fatal(err)
		}
		return dir
	}
	remember := func(input SharedInput, queuedRetry bool) {
		t.Helper()
		s := spec("experiment")
		s.SubmissionKey = input.NAS
		j := submit(t, q, s)
		if err := q.update(func() error {
			held := q.touchJob(j.ID)
			held.Attempt = 2
			held.Spec.SharedInputs = map[string]SharedInput{"DATA": input}
			if !queuedRetry {
				held.State, held.ReleaseConfirmed = "succeeded", true
				// Leave only the retained keyed answer as a source locator.
				q.touchSubmission(q.records.bindings[j.ID]).Job = held
				q.deleteJob(j.ID)
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	makeNAS := func(name string) (SharedInput, string) {
		t.Helper()
		ref := sharedFixtureFile(t, nas, name, "original "+name)
		input := SharedInput{NAS: name, SHA256: ref.SHA256, SizeBytes: ref.SizeBytes}
		return input, writeLegacyEntry(input, FileManifest{".": ref})
	}
	verified, verifiedPath := makeNAS("verified")
	remember(verified, false)
	repaired, repairedPath := makeNAS("source-changed")
	remember(repaired, false)
	cacheBudgetFixtureFile(t, filepath.Join(nas, repaired.NAS), []byte("wrong identity"), clock.Now())
	retry, retryPath := makeNAS("retry")
	remember(retry, true)
	held, heldPath := makeNAS("custody")
	remember(held, false)
	owner := &workerStore{dir: t.TempDir()}
	unpin, err := owner.pinSharedInput(root, held.key())
	if err != nil {
		t.Fatal(err)
	}
	defer unpin()
	_, orphanPath := makeNAS("no-retained-location")
	_, ref := retentionUpload(t, client, "queue-backed identity without job history")
	queuePath := writeLegacyEntry(SharedInput{SHA256: ref.SHA256, SizeBytes: ref.SizeBytes}, FileManifest{".": ref})
	storedAt := func(ref FileRef) time.Time {
		t.Helper()
		info, err := os.Stat(q.files.blob(ref))
		if err != nil {
			t.Fatal(err)
		}
		return info.ModTime()
	}
	queueAt := storedAt(ref)
	_, orphan := retentionJobInput(t, client, "unclaimed upload still eligible for queue cleanup")
	markedPath := writeLegacyEntry(SharedInput{SHA256: orphan.SHA256, SizeBytes: orphan.SizeBytes}, nil)
	_, retired := retentionUpload(t, client, "retired file still on disk")
	retiredPath := writeLegacyEntry(SharedInput{SHA256: retired.SHA256, SizeBytes: retired.SizeBytes}, nil)
	if err := q.update(func() error {
		q.s.RetiredJobFiles = map[string]bool{retired.SHA256: true}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	_, corrupt := retentionUpload(t, client, "queue copy before corruption")
	corruptPath := writeLegacyEntry(SharedInput{SHA256: corrupt.SHA256, SizeBytes: corrupt.SizeBytes}, nil)
	cacheBudgetFixtureFile(t, q.files.blob(corrupt), make([]byte, corrupt.SizeBytes), clock.Now())
	archive := sharedArchive(t, nas)
	archivePath := writeLegacyEntry(archive, nil)
	remember(archive, false)
	archiveSource := filepath.Join(nas, archive.NAS)
	if err := client.UploadFile(ctx, archiveSource, archive.ref()); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(archiveSource, filepath.Join(nas, "old-archive")); err != nil {
		t.Fatal(err)
	}
	reader, readerPath := makeNAS("active-reader")
	remember(reader, false)
	lock, err := c.cache.lock(ctx, reader.key()+".use", syscall.LOCK_SH)
	if err != nil {
		t.Fatal(err)
	}
	defer unlockEnvironment(lock)

	b := newWorkerDiskBudget(clock, nil)
	b.add(diskBudgetRoot{name: "shared_inputs", path: root, candidates: c.budgetCandidates, cacheFloor: true})
	c.budget = b
	clock.Advance(time.Minute)
	preview := b.prune(ctx, false)
	if len(preview.Entries) != 3 || len(preview.Warnings) != 5 || preview.ReclaimableBytes == 0 || preview.ReclaimedBytes != 0 {
		t.Fatalf("legacy preview = %+v", preview)
	}
	var estimated uint64
	for _, entry := range preview.Entries {
		estimated += entry.Bytes
	}
	if preview.ReclaimableBytes != estimated || !storedAt(ref).Equal(queueAt) {
		t.Fatal("preview misreported allocation or refreshed the queue's copy")
	}
	data, err := os.ReadFile(filepath.Join(verifiedPath, "ready.json"))
	if err != nil {
		t.Fatal(err)
	}
	var record sharedEntry
	if err := json.Unmarshal(data, &record); err != nil || record.Recovery != nil {
		t.Fatalf("preview wrote provenance: %+v %v", record, err)
	}
	// Reclaim the archive and other verified entries through the normal budget
	// path above the free-space floor. The operator apply must use the same proof.
	r := workerCacheUsage{LimitBytes: 0}
	r.trim(ctx, b.rootSnapshot())
	if r.ReclaimedBytes == 0 || r.RecoveryUnverifiedBytes == 0 || r.ProtectedBytes == 0 {
		t.Fatalf("automatic legacy recovery = %+v", r)
	}
	if report := b.prune(ctx, true); len(report.Entries) != 0 || len(report.Warnings) != 5 {
		t.Fatalf("legacy apply = %+v", report)
	}
	for _, path := range []string{verifiedPath, queuePath, archivePath} {
		if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("independently verified copy remained: %v", err)
		}
	}
	for _, path := range []string{repairedPath, retryPath, heldPath, orphanPath, readerPath, markedPath, retiredPath, corruptPath} {
		if _, err := os.Stat(path); err != nil {
			t.Fatalf("lost entry without eviction authority: %v", err)
		}
	}
	// Recheck recovery when the source owner restores the exact bytes.
	cacheBudgetFixtureFile(t, filepath.Join(nas, repaired.NAS), []byte("original "+repaired.NAS), clock.Now())
	if report := b.prune(ctx, true); len(report.Entries) != 1 || report.Entries[0].Entry != repaired.key() || !report.Entries[0].Removed {
		t.Fatalf("legacy apply after restoring source = %+v", report)
	}
	if _, err := os.Stat(repairedPath); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("restored copy was not reclaimed: %v", err)
	}
}
