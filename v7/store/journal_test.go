package store

import (
	"database/sql/driver"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"slices"
	"testing"
	"time"

	"mycelium/v7/contract"

	"modernc.org/sqlite"
)

func TestJournalSeed(t *testing.T) {
	now := time.Unix(1000, 0).UTC()
	root := t.TempDir()
	path, copyPath := filepath.Join(root, "source.db"), filepath.Join(root, "seed.db")
	d := batchDB(t, path, now)
	if _, err := d.BackupSeed(t.Context(), copyPath); err == nil {
		t.Fatal("published an unjournaled seed")
	}
	if _, err := d.Write(func(tx *Tx) error {
		// A pre-migration image. Only the source may translate it on restart.
		if _, err := tx.tx.Exec("DELETE FROM meta WHERE key='completion_deliveries'"); err != nil {
			return err
		}
		j := Job{ID: "j", State: contract.StateSucceeded, Notify: "watch", FinishedAt: &now}
		if err := tx.Put(Jobs, j.ID, j, "p", 0, now.UnixNano()); err != nil {
			return err
		}
		return tx.Put(Settings, contract.SettingNotifyDeliveries, map[string]contract.WebhookOutcome{"j": {Failures: 2}})
	}); err != nil {
		t.Fatal(err)
	}
	if err := d.StartJournal(); err != nil {
		t.Fatal(err)
	}
	pin, err := d.BackupSeed(t.Context(), copyPath)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := d.BackupSeed(t.Context(), copyPath); !errors.Is(err, os.ErrExist) {
		t.Fatalf("seed overwrite: %v", err)
	}
	if wrong, err := Open(copyPath, contract.NewFakeClock(now)); err == nil {
		wrong.Close()
		t.Fatal("opened seed as standalone")
	}
	seed, err := OpenSeed(copyPath)
	if err != nil {
		t.Fatal(err)
	}
	defer seed.Close()
	if seed.Seq() != 1 || len(tableRows(t, seed, Settings)) != 1 || len(tableRows(t, seed, CompletionDeliveries)) != 0 {
		t.Fatal("seed independently migrated")
	}
	if _, err := seed.Write(func(tx *Tx) error { return tx.Put(Settings, "other", true) }); !errors.Is(err, errSeed) {
		t.Fatalf("seed write: %v", err)
	}
	if _, err := seed.Prune(now.Add(time.Hour), 1); !errors.Is(err, errSeed) {
		t.Fatalf("seed prune: %v", err)
	}
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	d = batchDB(t, path, now)
	if d.Seq() != 2 {
		t.Fatalf("source migration sequence %d", d.Seq())
	}
	if err := d.StartJournal(); err != nil {
		t.Fatal(err)
	}
	if n, err := d.Prune(now.Add(time.Second), 1); err != nil || n != 2 {
		t.Fatalf("pruned %d, want a complete sequence: %v", n, err)
	}
	if seq, err := d.Write(func(*Tx) error { return nil }); err != nil || seq != 3 {
		t.Fatalf("empty write: %d %v", seq, err)
	}
	if _, err := d.Write(func(tx *Tx) error {
		_, err := tx.Append(Logs, "log", "j", now.UnixNano())
		return err
	}); err != nil {
		t.Fatal(err)
	}
	round := prepare(t, d, "round", func(*Tx) error { return nil })
	if _, err := d.ApplyBatch(round); err != nil {
		t.Fatal(err)
	}
	for seq := seed.Seq() + 1; seq <= d.Seq(); seq++ {
		data, err := d.JournalBatch(pin, seq)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := seed.ApplyBatch(data); err != nil {
			t.Fatalf("replay %d: %v", seq, err)
		}
	}
	for _, table := range []string{"meta", "changes", "receipts", "sqlite_sequence", Jobs, CompletionDeliveries, Settings, Logs} {
		if !reflect.DeepEqual(tableRows(t, seed, table), tableRows(t, d, table)) {
			t.Errorf("%s differed after replay", table)
		}
	}
	if len(tableRows(t, seed, "migration_journal")) != 0 || len(tableRows(t, seed, "migration_pins")) != 0 {
		t.Fatal("seed retained the source journal")
	}
	if _, err := d.w.Exec("DELETE FROM migration_journal WHERE seq=?", d.Seq()); err != nil {
		t.Fatal(err)
	}
	if _, err := d.JournalBatch(pin, d.Seq()); err == nil {
		t.Fatal("accepted a gap")
	}
	if _, err := d.Write(func(tx *Tx) error { return tx.Put(Settings, "lost", true) }); err == nil {
		t.Fatal("wrote past a missing tail")
	}
}

// Exit the child inside the last statement and again inside the first
// post-commit callback. Neither process closes its WAL connections.
func TestJournalProcessCrash(t *testing.T) {
	now := time.Unix(1000, 0).UTC()
	const crash = 42
	if point := os.Getenv("MYCE_TEST_JOURNAL_CRASH"); point != "" {
		sqlite.MustRegisterScalarFunction("exit_now", 0, func(*sqlite.FunctionContext, []driver.Value) (driver.Value, error) {
			os.Exit(crash)
			return nil, nil
		})
		d := batchDB(t, os.Getenv("MYCE_TEST_JOURNAL_DB"), now)
		if point == "before" {
			if _, err := d.w.Exec(`CREATE TEMP TRIGGER crash AFTER INSERT ON migration_journal BEGIN SELECT exit_now(); END`); err != nil {
				t.Fatal(err)
			}
		} else {
			d.Subscribe(func(Commit) { os.Exit(crash) })
		}
		write := func(tx *Tx) error { return tx.Put(Settings, "fact", true) }
		var err error
		if os.Getenv("MYCE_TEST_JOURNAL_MODE") == "internal" {
			_, err = d.Write(write)
		} else {
			_, err = d.ApplyBatch(prepare(t, d, "client", write))
		}
		t.Fatalf("missed crash boundary: %v", err)
	}
	for _, mode := range []string{"internal", "client"} {
		t.Run(mode, func(t *testing.T) {
			checkJournalCrash(t, mode, now, crash)
		})
	}
}

func runCrashChild(t *testing.T, test string, code int, env ...string) {
	t.Helper()
	cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^"+test+"$")
	cmd.Env = append(os.Environ(), env...)
	output, err := cmd.CombinedOutput()
	var exit *exec.ExitError
	if !errors.As(err, &exit) || exit.ExitCode() != code {
		t.Fatalf("child %s: %v %s", test, err, output)
	}
}

func checkJournalCrash(t *testing.T, mode string, now time.Time, crash int) {
	path := filepath.Join(t.TempDir(), "queue.db")
	d := batchDB(t, path, now)
	if err := d.StartJournal(); err != nil {
		t.Fatal(err)
	}
	if err := d.pinSeed("crash"); err != nil {
		t.Fatal(err)
	}
	for want, point := range []string{"before", "after"} {
		if err := d.Close(); err != nil {
			t.Fatal(err)
		}
		runCrashChild(t, "TestJournalProcessCrash", crash, "MYCE_TEST_JOURNAL_CRASH="+point, "MYCE_TEST_JOURNAL_DB="+path, "MYCE_TEST_JOURNAL_MODE="+mode)
		d = batchDB(t, path, now)
		if d.Seq() != uint64(want) {
			t.Fatalf("%s commit: seq=%d", point, d.Seq())
		}
		for _, table := range []string{Settings, "changes", "migration_journal"} {
			if n := len(tableRows(t, d, table)); n != want {
				t.Fatalf("%s commit: %s has %d rows, want %d", point, table, n, want)
			}
		}
		if mode == "client" && len(tableRows(t, d, "receipts")) != want {
			t.Fatal("client receipt detached from commit")
		}
	}
	data, err := d.JournalBatch("crash", 1)
	if err != nil {
		t.Fatal(err)
	}
	var b writeBatch
	if err := b.decode(data); err != nil || b.Receipt.Seq != 1 || b.JournalOnly != (mode == "internal") {
		t.Fatalf("missing journal receipt: %+v %v", b.Receipt, err)
	}
}

func TestJournalBackupWhileWriting(t *testing.T) {
	now := time.Unix(1000, 0).UTC()
	root := t.TempDir()
	d := batchDB(t, filepath.Join(root, "source.db"), now)
	if _, err := d.w.Exec("INSERT INTO files(id,data) VALUES('large',zeroblob(4194304))"); err != nil {
		t.Fatal(err)
	}
	if err := d.StartJournal(); err != nil {
		t.Fatal(err)
	}
	if err := d.pinSeed("copy"); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(root, "seed.db")
	steps := 0
	err := d.copySeed(t.Context(), "copy", path, func() error {
		steps++
		if steps > 8 {
			return errors.New("backup restarted under continuous writes")
		}
		_, err := d.Write(func(tx *Tx) error { return tx.Put(Settings, "step", steps) })
		return err
	})
	if err != nil || steps < 2 {
		t.Fatalf("copy interleaved with %d commits: %v", steps, err)
	}
	seed, err := OpenSeed(path)
	if err != nil {
		t.Fatal(err)
	}
	defer seed.Close()
	if seed.Seq() != 0 || len(tableRows(t, seed, Settings)) != 0 {
		t.Fatal("backup moved to a later snapshot")
	}
	for seq := uint64(1); seq <= uint64(steps); seq++ {
		data, err := d.JournalBatch("copy", seq)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := seed.ApplyBatch(data); err != nil {
			t.Fatal(err)
		}
	}
	if !reflect.DeepEqual(tableRows(t, seed, Settings), tableRows(t, d, Settings)) {
		t.Fatal("seed missed concurrent writes")
	}
}

func backupSeed(t *testing.T, d *DB) string {
	t.Helper()
	pin, err := d.BackupSeed(t.Context(), filepath.Join(t.TempDir(), "seed.db"))
	if err != nil {
		t.Fatal(err)
	}
	return pin
}

func TestRecoverSeedPinsAfterCrash(t *testing.T) {
	const crash = 42
	now := time.Unix(1000, 0).UTC()
	if path := os.Getenv("MYCE_TEST_PIN_SOURCE"); path != "" {
		source := batchDB(t, path, now)
		if _, err := source.BackupSeed(t.Context(), filepath.Join(filepath.Dir(path), "orphan.db")); err != nil {
			t.Fatal(err)
		}
		// The source committed the pin. The coordinator lost the return
		// value before it durably recorded the new copy.
		os.Exit(crash)
	}

	path := filepath.Join(t.TempDir(), "queue.db")
	d := batchDB(t, path, now)
	if err := d.StartJournal(); err != nil {
		t.Fatal(err)
	}
	saved := backupSeed(t, d)
	if _, err := d.Write(func(tx *Tx) error { return tx.Put(Settings, "retained", true) }); err != nil {
		t.Fatal(err)
	}
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	runCrashChild(t, t.Name(), crash, "MYCE_TEST_PIN_SOURCE="+path)
	d = batchDB(t, path, now)
	pins, err := d.SeedPins()
	if err != nil || len(pins) != 2 || !slices.Contains(pins, saved) || slices.Contains(pins, "") {
		t.Fatalf("could not recover the saved and orphan pins: %q %v", pins, err)
	}
	for _, pin := range pins {
		if pin != saved {
			if err := d.ReleaseSeed(pin); err != nil {
				t.Fatal(err)
			}
		}
	}
	if d.StopJournal() == nil {
		t.Fatal("recovery dropped the saved copy")
	}
	if _, err := d.JournalBatch(saved, 1); err != nil {
		t.Fatalf("lost history for the saved copy: %v", err)
	}
	if err := d.ReleaseSeed(saved); err != nil {
		t.Fatal(err)
	}
	if err := d.StopJournal(); err != nil || d.Seq() != 1 {
		t.Fatalf("could not stop the idle journal after recovery: %v", err)
	}
}

func TestJournalExpiresAbandonedSeed(t *testing.T) {
	now := time.Unix(1000, 0).UTC()
	path := filepath.Join(t.TempDir(), "queue.db")
	d := batchDB(t, path, now)
	if err := d.StartJournal(); err != nil {
		t.Fatal(err)
	}
	abandoned, healthy := backupSeed(t, d), backupSeed(t, d)
	for i := range maxSeedLag {
		if _, err := d.Write(func(tx *Tx) error { return tx.Put(Settings, "step", i) }); err != nil {
			t.Fatal(err)
		}
		if (i+1)%128 == 0 {
			if err := d.AdvanceSeed(healthy, d.Seq()); err != nil {
				t.Fatal(err)
			}
		}
	}
	if _, err := d.JournalBatch(abandoned, 1); err != nil {
		t.Fatalf("expired at the inclusive lag limit: %v", err)
	}
	if err := d.AdvanceSeed(abandoned, 0); err != nil {
		t.Fatal(err)
	}
	if _, err := d.ApplyBatch(prepare(t, d, "client", func(*Tx) error { return nil })); err != nil {
		t.Fatal(err)
	}
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	d = batchDB(t, path, now)
	if d.AdvanceSeed(abandoned, d.Seq()) == nil || d.ReleaseSeed(abandoned) == nil {
		t.Fatal("expired pin still owns the journal after restart")
	}
	if _, err := d.JournalBatch(healthy, 1); err == nil {
		t.Fatal("abandoned history survived the expiry transaction")
	}
	if _, err := d.JournalBatch(healthy, d.Seq()); err != nil {
		t.Fatalf("healthy seed lost its next batch: %v", err)
	}
	if _, err := d.JournalBatch(abandoned, d.Seq()); err == nil {
		t.Fatal("expired pin read a batch retained for another copy")
	}
	if err := d.AdvanceSeed(healthy, d.Seq()); err != nil {
		t.Fatal(err)
	}
	if len(tableRows(t, d, "migration_journal")) != 0 {
		t.Fatal("healthy seed could not retire acknowledged history")
	}
	fresh := backupSeed(t, d)
	if fresh == abandoned || d.AdvanceSeed(abandoned, d.Seq()) == nil {
		t.Fatal("reseed revived the old pin")
	}
	if _, err := d.Write(func(tx *Tx) error { return tx.Put(Settings, "new", true) }); err != nil {
		t.Fatal(err)
	}
	if _, err := d.JournalBatch(fresh, d.Seq()); err != nil {
		t.Fatalf("fresh backup could not resume: %v", err)
	}
}

func TestJournalRetiresOnlyAcknowledgedHistory(t *testing.T) {
	now := time.Unix(1000, 0).UTC()
	path := filepath.Join(t.TempDir(), "queue.db")
	d := batchDB(t, path, now)
	if err := d.StartJournal(); err != nil {
		t.Fatal(err)
	}
	fast, slow := backupSeed(t, d), backupSeed(t, d)
	for i := range 3 {
		if _, err := d.Write(func(tx *Tx) error { return tx.Put(Settings, fmt.Sprint(i), true) }); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := d.ApplyBatch(prepare(t, d, "client", func(*Tx) error { return nil })); err != nil {
		t.Fatal(err)
	}
	if err := d.AdvanceSeed(fast, 4); err != nil {
		t.Fatal(err)
	}
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	d = batchDB(t, path, now)
	if err := d.AdvanceSeed(slow, 2); err != nil {
		t.Fatal(err)
	}
	if d.StopJournal() == nil || d.AdvanceSeed(slow, 1) == nil || d.AdvanceSeed(slow, 5) == nil {
		t.Fatal("accepted early stop, stale or future acknowledgement")
	}
	for seq := uint64(1); seq <= 4; seq++ {
		if _, err := d.JournalBatch(slow, seq); (err == nil) != (seq > 2) {
			t.Fatalf("wrong history retained at %d: %v", seq, err)
		}
	}
	if err := d.ReleaseSeed(slow); err != nil {
		t.Fatal(err)
	}
	if len(tableRows(t, d, "migration_journal")) != 0 || len(tableRows(t, d, "receipts")) != 1 {
		t.Fatal("expected only the client receipt after retirement")
	}
	if err := d.ReleaseSeed(fast); err != nil {
		t.Fatal(err)
	}
	if err := d.StopJournal(); err != nil {
		t.Fatal(err)
	}
	if _, err := d.Write(func(tx *Tx) error { return tx.Put(Settings, "after", true) }); err != nil || len(tableRows(t, d, "migration_journal")) != 0 {
		t.Fatalf("journal kept growing after stop: %v", err)
	}
}
