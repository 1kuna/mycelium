package store

import (
	"bytes"
	"database/sql"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/internal/memberfs"
)

func TestJournalByteBoundary(t *testing.T) {
	now := time.Unix(1000, 0)
	path := filepath.Join(t.TempDir(), "source.db")
	d := batchDB(t, path, now)
	data := prepare(t, d, "client", func(tx *Tx) error {
		return tx.Put(Settings, "value", strings.Repeat("x", 2048))
	})
	limit := int64(len(data))
	for _, invalid := range []int64{-1, 0, 1 << 60} {
		if _, err := d.StartJournalWithLimit(invalid); !errors.Is(err, ErrJournalBudget) {
			t.Fatalf("accepted invalid budget %d: %v", invalid, err)
		}
	}
	j, err := d.StartJournalWithLimit(limit)
	if err != nil {
		t.Fatal(err)
	}
	slow, _ := backupSeed(t, j)
	fast, _ := backupSeed(t, j)
	if _, err := d.ApplyBatch(data); err != nil {
		t.Fatal(err)
	}
	if _, err := d.JournalBatch(slow, 1); err != nil {
		t.Fatalf("expired at inclusive byte limit: %v", err)
	}
	if err := j.AdvanceSeed(fast, 1); err != nil {
		t.Fatal(err)
	}
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	d = batchDB(t, path, now)
	// Write before a coordinator can reinstall its in-memory settings.
	if _, err := d.Write(func(tx *Tx) error { return tx.Put(Settings, "next", true) }); err != nil {
		t.Fatal(err)
	}
	requireExpired := func(op string, err error) {
		t.Helper()
		var hold *memberfs.BootstrapHold
		if !errors.Is(err, errPublicationExpired) || !errors.As(err, &hold) ||
			hold.Hold.Code != contract.ReasonCustodyUnconfirmed || !strings.Contains(hold.Hold.Next, "fresh backup") {
			t.Fatalf("%s missing fresh-backup hold: %v", op, err)
		}
	}
	_, err = d.JournalBatch(slow, 2)
	requireExpired("JournalBatch", err)
	// Even the cursor at 1 cannot cross a gap at 2. The first batch
	// still occupies the entire budget until the coordinator returns.
	if pins, err := d.SeedPins(); err != nil || len(pins) != 0 {
		t.Fatalf("pin survived an unrecorded commit: %v %v", pins, err)
	}
	if got := checkJournalBytes(t, d, limit); got != limit {
		t.Fatalf("expired bytes reclaimed by the writer: %d", got)
	}
	if _, err := d.StartJournalWithLimit(limit + 1); !errors.Is(err, ErrJournalBudget) {
		t.Fatalf("changed an active byte budget: %v", err)
	}
	j = startJournal(t, d)
	if j.disk.limit != uint64(limit) {
		t.Fatal("forgot persisted limit")
	}
	requireExpired("AdvanceSeed", j.AdvanceSeed(fast, 2))
	checkJournalBytes(t, d, 0)
	current, _ := backupSeed(t, j)
	if _, err := d.Write(func(tx *Tx) error {
		return tx.Put(Settings, "oversized", strings.Repeat("z", len(data)*2))
	}); err != nil || d.Seq() != 3 {
		t.Fatalf("oversized write lost queue commit: %v", err)
	}
	if err := j.AdvanceSeed(current, 3); err == nil {
		t.Fatal("oversized batch left a replayable pin")
	}
	checkJournalBytes(t, d, 0)
	fresh, _ := backupSeed(t, j)
	if _, err := d.Write(func(tx *Tx) error { return tx.Put(Settings, "after", true) }); err != nil {
		t.Fatal(err)
	}
	if _, err := d.JournalBatch(fresh, 4); err != nil {
		t.Fatalf("oversized write broke subsequent replay: %v", err)
	}
}

func checkJournalBytes(t *testing.T, d *DB, limit int64) int64 {
	t.Helper()
	var actual, retained int64
	if err := d.r.QueryRow(`SELECT retained,(SELECT coalesce(sum(length(batch)),0) FROM migration_journal) +
		(SELECT coalesce(sum(length(batch)),0) FROM migration_parts)
		FROM migration_budget WHERE id=1`).Scan(&retained, &actual); err != nil {
		t.Fatal(err)
	}
	if retained != actual || actual > limit {
		t.Fatalf("journal bytes charged %d, actual %d, limit %d", retained, actual, limit)
	}
	return retained
}

func TestJournalReclaimRestart(t *testing.T) {
	now := time.Unix(1000, 0)
	path := filepath.Join(t.TempDir(), "source.db")
	d := batchDB(t, path, now)
	data := prepare(t, d, "client", func(tx *Tx) error {
		return tx.Put(Settings, "value", strings.Repeat("x", 1<<20))
	})
	limit := int64(len(data))
	j, err := d.StartJournalWithLimit(limit)
	if err != nil {
		t.Fatal(err)
	}
	pin, _ := backupSeed(t, j)
	if _, err := d.ApplyBatch(data); err != nil {
		t.Fatal(err)
	}
	if got, err := d.JournalBatch(pin, 1); err != nil || !bytes.Equal(got, data) {
		t.Fatalf("large batch replay differed: %v", err)
	}
	// Interrupt the second step. The floor and the first 512 KiB of
	// reclamation must already be durable, with all other bytes charged.
	if _, err := d.w.Exec(`CREATE TEMP TRIGGER interrupt BEFORE DELETE ON migration_parts
		WHEN (SELECT retained<max_bytes FROM migration_budget)
		BEGIN SELECT RAISE(ABORT,'interrupt reclamation'); END`); err != nil {
		t.Fatal(err)
	}
	if err := j.AdvanceSeed(pin, 1); err == nil || !strings.Contains(err.Error(), "interrupt reclamation") {
		t.Fatalf("missed interruption: %v", err)
	}
	if got := checkJournalBytes(t, d, limit); got != limit-524288 {
		t.Fatalf("unbounded reclamation step left %d bytes", got)
	}
	if _, err := d.JournalBatch(pin, 1); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("read behind the durable floor: %v", err)
	}
	if _, err := d.Write(func(tx *Tx) error { return tx.Put(Settings, "next", 2) }); err != nil {
		t.Fatal(err)
	}
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	d = batchDB(t, path, now)
	j = startJournal(t, d)
	tail, err := d.JournalBatch(pin, 2)
	if err != nil {
		t.Fatalf("reclamation lost live tail: %v", err)
	}
	if got := checkJournalBytes(t, d, limit); got != int64(len(tail)) {
		t.Fatalf("takeover left %d bytes for a %d byte tail", got, len(tail))
	}
	if err := j.AdvanceSeed(pin, 2); err != nil {
		t.Fatal(err)
	}
	checkJournalBytes(t, d, 0)
}

func TestJournalExpiresDuringBackup(t *testing.T) {
	d := batchDB(t, filepath.Join(t.TempDir(), "source.db"), time.Unix(1000, 0))
	if _, err := d.w.Exec("INSERT INTO files(id,data) VALUES('large',zeroblob(4194304))"); err != nil {
		t.Fatal(err)
	}
	if _, err := d.StartJournalWithLimit(1); err != nil {
		t.Fatal(err)
	}
	root := t.TempDir()
	if err := pinTestSeed(t, d, "copy", filepath.Join(root, "seed.db")); err != nil {
		t.Fatal(err)
	}
	dir, err := os.OpenRoot(root)
	if err != nil {
		t.Fatal(err)
	}
	defer dir.Close()
	if err := dir.WriteFile("seed.db", nil, 0600); err != nil {
		t.Fatal(err)
	}
	created, err := dir.Stat("seed.db")
	if err != nil {
		t.Fatal(err)
	}
	err = d.copySeed(t.Context(), seedStage{dir, dir, "copy", "seed.db"}, created, func() error {
		if d.Seq() != 0 {
			return nil
		}
		_, err := d.Write(func(tx *Tx) error { return tx.Put(Settings, "during", true) })
		return err
	})
	var hold *memberfs.BootstrapHold
	if d.Seq() != 1 || !errors.Is(err, errPublicationExpired) || !errors.As(err, &hold) ||
		hold.Hold.Code != contract.ReasonCustodyUnconfirmed || !strings.Contains(hold.Hold.Next, "fresh backup") {
		t.Fatalf("missing backup expiry hold: %v", err)
	}
}

func TestJournalBytesAtPublication(t *testing.T) {
	now := time.Unix(1000, 0)
	root := t.TempDir()
	dbPath := filepath.Join(root, "source.db")
	d := batchDB(t, dbPath, now)
	large := prepare(t, d, "first", func(tx *Tx) error {
		return tx.Put(Settings, "fact", strings.Repeat("a", 1024))
	})
	j, err := d.StartJournalWithLimit(int64(len(large)))
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(root, "copy.db")
	expired, err := j.publishSeed(t.Context(), seedPaths(path), func(s seedStage, file string) error {
		if err := linkSeed(s, file); err != nil {
			return err
		}
		if _, err := d.ApplyBatch(large); err != nil {
			return err
		}
		_, err := d.Write(func(tx *Tx) error { return tx.Put(Settings, "next", true) })
		return err
	}, captureSeed)
	if !errors.Is(err, errPublicationExpired) || expired == "" || d.Seq() != 2 {
		t.Fatalf("acknowledged byte-expired publication: %q %v", expired, err)
	}
	var hold *memberfs.BootstrapHold
	if !errors.As(err, &hold) || hold.Hold.Code != contract.ReasonCustodyUnconfirmed || !strings.Contains(hold.Hold.Next, "fresh backup") {
		t.Fatalf("missing reseed action: %v", err)
	}
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	d = batchDB(t, dbPath, now)
	j = startJournal(t, d)
	fresh, err := j.BackupSeed(t.Context(), seedPaths(path))
	if err != nil || fresh == expired || j.AdvanceSeed(fresh, 2) != nil {
		t.Fatalf("byte expiry blocked same-path recovery: %q %v", fresh, err)
	}
}

func TestLegacyJournalBytes(t *testing.T) {
	d := batchDB(t, filepath.Join(t.TempDir(), "source.db"), time.Unix(1000, 0))
	j := startJournal(t, d)
	if j.disk.limit != 64<<20 {
		t.Fatalf("unexpected rehearsal default %d", j.disk.limit)
	}
	pin, _ := backupSeed(t, j)
	write := func(tx *Tx) error { return tx.Put(Settings, "n", d.seq) }
	if _, err := d.Write(write); err != nil {
		t.Fatal(err)
	}
	if err := j.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := d.w.Exec("DROP TABLE migration_budget"); err != nil {
		t.Fatal(err)
	}
	if _, err := d.Write(write); err != nil {
		t.Fatalf("legacy active writer could not account for bytes: %v", err)
	}
	checkJournalBytes(t, d, DefaultJournalBytes)
	j = startJournal(t, d)
	if _, err := d.JournalBatch(pin, 1); err != nil {
		t.Fatalf("upgrade lost earlier batch: %v", err)
	}
	if err := j.ReleaseSeed(pin); err != nil {
		t.Fatal(err)
	}
	if err := j.StopJournal(); err != nil {
		t.Fatal(err)
	}
	if _, err := d.StartJournalWithLimit(1024); err != nil {
		t.Fatalf("new migration inherited retired budget: %v", err)
	}
}

func TestJournalHeadroom(t *testing.T) {
	dir := t.TempDir()
	d := batchDB(t, filepath.Join(dir, "queue.db"), time.Unix(1000, 0))
	j := startJournal(t, d)
	var image uint64
	if err := d.r.QueryRow("SELECT page_count*page_size FROM pragma_page_count,pragma_page_size").Scan(&image); err != nil {
		t.Fatal(err)
	}
	const floor = 40 << 30
	const source = (64 + 32 + 128) << 20
	staged := 2 * (image + 96<<20)
	var available uint64
	separate := false
	j.disk.usage = func(file *os.File) (string, uint64, uint64, error) {
		if separate && file != j.lock {
			return "destination", floor + staged, 1 << 40, nil
		}
		return "source", floor + available, 1 << 40, nil
	}
	path := filepath.Join(dir, "copy.db")
	refuse := func(role string) {
		t.Helper()
		_, err := j.BackupSeed(t.Context(), seedPaths(path))
		if !errors.Is(err, ErrJournalBudget) || !errors.Is(err, syscall.ENOSPC) {
			t.Fatalf("admitted copy without disk headroom: %v", err)
		}
		var hold *memberfs.BootstrapHold
		if !errors.As(err, &hold) || hold.Hold.Code != contract.ReasonStorageDown ||
			!strings.Contains(hold.Hold.Detail, role+" directory") || !strings.Contains(hold.Hold.Next, "free space") {
			t.Fatalf("missing %s disk hold: %v", role, err)
		}
		if pins, err := d.SeedPins(); err != nil || len(pins) != 0 {
			t.Fatalf("disk refusal spent a pin: %v %v", pins, err)
		}
	}
	available = staged - 1
	refuse("queue")
	available = source + staged - 1
	refuse("source")
	available++
	root, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	release, err := j.reserveCopy(root)
	if err != nil {
		t.Fatalf("exact capacity refused: %v", err)
	}
	available = source + 2*staged - 1
	refuse("source")
	release()
	separate = true
	available = source - 1
	refuse("source")
	available++
	if _, err := j.BackupSeed(t.Context(), seedPaths(path)); err != nil {
		t.Fatalf("independent destination charged twice: %v", err)
	}
}
