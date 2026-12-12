package store

import (
	"database/sql/driver"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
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
	if err := d.BackupSeed(t.Context(), copyPath); err == nil {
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
	if err := d.BackupSeed(t.Context(), copyPath); err != nil {
		t.Fatal(err)
	}
	if err := d.BackupSeed(t.Context(), copyPath); !errors.Is(err, os.ErrExist) {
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
		data, err := d.JournalBatch(seq)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := seed.ApplyBatch(data); err != nil {
			t.Fatalf("replay %d: %v", seq, err)
		}
	}
	for _, table := range []string{"meta", "changes", "receipts", "sqlite_sequence", "migration_journal", Jobs, CompletionDeliveries, Settings, Logs} {
		if !reflect.DeepEqual(tableRows(t, seed, table), tableRows(t, d, table)) {
			t.Errorf("%s differed after replay", table)
		}
	}
	if _, err := d.w.Exec("DELETE FROM migration_journal WHERE seq=?", d.Seq()); err != nil {
		t.Fatal(err)
	}
	if _, err := d.JournalBatch(d.Seq()); err == nil {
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
		_, err := d.Write(func(tx *Tx) error { return tx.Put(Settings, "fact", true) })
		t.Fatalf("missed crash boundary: %v", err)
	}
	path := filepath.Join(t.TempDir(), "queue.db")
	d := batchDB(t, path, now)
	if err := d.StartJournal(); err != nil {
		t.Fatal(err)
	}
	for want, point := range []string{"before", "after"} {
		if err := d.Close(); err != nil {
			t.Fatal(err)
		}
		cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestJournalProcessCrash$")
		cmd.Env = append(os.Environ(), "MYCE_TEST_JOURNAL_CRASH="+point, "MYCE_TEST_JOURNAL_DB="+path)
		output, err := cmd.CombinedOutput()
		var exit *exec.ExitError
		if !errors.As(err, &exit) || exit.ExitCode() != crash {
			t.Fatalf("child %s: %v %s", point, err, output)
		}
		d = batchDB(t, path, now)
		if d.Seq() != uint64(want) {
			t.Fatalf("%s commit: seq=%d", point, d.Seq())
		}
		for _, table := range []string{Settings, "changes", "receipts", "migration_journal"} {
			if n := len(tableRows(t, d, table)); n != want {
				t.Fatalf("%s commit: %s has %d rows, want %d", point, table, n, want)
			}
		}
	}
	if _, err := d.JournalBatch(1); err != nil {
		t.Fatal(err)
	}
}
