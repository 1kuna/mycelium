package store

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"runtime"
	"slices"
	"testing"
	"time"

	"mycelium/v7/contract"

	"modernc.org/sqlite"

	"mycelium/v7/internal/testhost"
)

func startJournal(t *testing.T, d *DB) *Journal {
	t.Helper()
	j, err := d.StartJournal()
	if err != nil {
		t.Fatal(err)
	}
	return j
}

func pinTestSeed(t *testing.T, d *DB, id, path string) error {
	t.Helper()
	dir, err := os.OpenRoot(filepath.Dir(path))
	if err != nil {
		t.Fatal(err)
	}
	defer dir.Close()
	return d.pinSeed(id, path, dir)
}

func TestJournalSeed(t *testing.T) {
	now := time.Unix(1000, 0).UTC()
	root := t.TempDir()
	path, copyPath := filepath.Join(root, "source.db"), filepath.Join(root, "seed.db")
	d := batchDB(t, path, now)
	if _, err := (&Journal{db: d}).BackupSeed(t.Context(), seedPaths(copyPath)); !errors.Is(err, errJournalOwner) {
		t.Fatal("published an unjournaled seed")
	}
	if err := pinTestSeed(t, d, "unowned", copyPath); err == nil {
		t.Fatal("pinned without a journal")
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
	j := startJournal(t, d)
	pin, err := j.BackupSeed(t.Context(), seedPaths(copyPath))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := j.BackupSeed(t.Context(), seedPaths(copyPath)); !errors.Is(err, os.ErrExist) {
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
	if _, err := seed.SeedPins(); !errors.Is(err, errSeed) {
		t.Fatalf("seed listed source pins: %v", err)
	}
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
	startJournal(t, d)
	for _, want := range []int64{1, 1} {
		if n, err := d.Prune(now.Add(time.Second), 1); err != nil || n != want {
			t.Fatalf("pruned %d, want %d: %v", n, want, err)
		}
	}
	if seq, err := d.Write(func(*Tx) error { return nil }); err != nil || seq != 4 { // each prune is a journaled write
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
	testhost.InheritSlot(cmd)
	output, err := cmd.CombinedOutput()
	var exit *exec.ExitError
	if !errors.As(err, &exit) || exit.ExitCode() != code {
		t.Fatalf("child %s: %v %s", test, err, output)
	}
}

func checkJournalCrash(t *testing.T, mode string, now time.Time, crash int) {
	path := filepath.Join(t.TempDir(), "queue.db")
	d := batchDB(t, path, now)
	startJournal(t, d)
	if err := pinTestSeed(t, d, "crash", path+".seed"); err != nil {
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
	d := batchDB(t, filepath.Join(t.TempDir(), "source.db"), now)
	if _, err := d.w.Exec("INSERT INTO files(id,data) VALUES('large',zeroblob(4194304))"); err != nil {
		t.Fatal(err)
	}
	startJournal(t, d)
	path := filepath.Join(root, "seed.db")
	if err := pinTestSeed(t, d, "copy", path); err != nil {
		t.Fatal(err)
	}
	steps := 0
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
	err = d.copySeed(t.Context(), seedStage{dir, dir, "copy", path}, created, func() error {
		steps++
		if steps == 1 && runtime.GOOS != "windows" {
			if err := os.Rename(root, root+".moved"); err != nil {
				return err
			}
			if err := os.Mkdir(root, 0700); err != nil {
				return err
			}
		}
		if steps > 8 {
			return errors.New("backup restarted under continuous writes")
		}
		_, err := d.Write(func(tx *Tx) error { return tx.Put(Settings, "step", steps) })
		return err
	})
	if err != nil || steps < 2 {
		t.Fatalf("copy interleaved with %d commits: %v", steps, err)
	}
	if runtime.GOOS != "windows" {
		if err := os.Remove(root); err != nil {
			t.Fatalf("backup wrote through exchanged parent: %v", err)
		}
		if err := os.Rename(root+".moved", root); err != nil {
			t.Fatal(err)
		}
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

func (j *Journal) backupSeed(ctx context.Context, path string, link func(string, string) error) (string, error) {
	return j.publishSeed(ctx, seedPaths(path), func(s seedStage, file string) error {
		return link(filepath.Join(s.private.Name(), file), path)
	}, captureSeed)
}

func backupSeed(t *testing.T, j *Journal) (string, string) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "seed.db")
	pin, err := j.BackupSeed(t.Context(), seedPaths(path))
	if err != nil {
		t.Fatal(err)
	}
	return pin, path
}

func TestRecoverSeedPinsAfterCrash(t *testing.T) {
	const crash = 42
	now := time.Unix(1000, 0).UTC()
	if path := os.Getenv("MYCE_TEST_PIN_SOURCE"); path != "" {
		source := batchDB(t, path, now)
		j := startJournal(t, source)
		_, err := j.backupSeed(t.Context(), path+".orphan", func(string, string) error {
			os.Exit(crash)
			return nil
		})
		t.Fatalf("missed pre-link crash: %v", err)
	}

	path := filepath.Join(t.TempDir(), "queue.db")
	d := batchDB(t, path, now)
	j := startJournal(t, d)
	saved, savedPath := backupSeed(t, j)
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
	dir := filepath.Dir(savedPath)
	if err := os.Rename(dir, dir+".offline"); err != nil {
		t.Fatal(err)
	}
	if _, err := d.StartJournal(); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("ignored unavailable inventory directory: %v", err)
	}
	if err := os.Rename(dir+".offline", dir); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(savedPath, savedPath+".aside"); err != nil {
		t.Fatal(err)
	}
	if _, err := d.StartJournal(); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("forgot a confirmed publication: %v", err)
	}
	if err := batchDB(t, savedPath, now).Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := d.StartJournal(); err == nil {
		t.Fatal("reconciled from an invalid seed inventory")
	}
	if err := os.Remove(savedPath); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(savedPath+".aside", savedPath); err != nil {
		t.Fatal(err)
	}
	if after, err := d.SeedPins(); err != nil || !slices.Equal(after, pins) {
		t.Fatalf("failed recovery changed pins: %q %v", after, err)
	}
	j = startJournal(t, d)
	if after, err := d.SeedPins(); err != nil || !slices.Equal(after, []string{saved}) {
		t.Fatalf("reconciliation left pins %q: %v", after, err)
	}
	if j.StopJournal() == nil {
		t.Fatal("recovery dropped the saved copy")
	}
	if _, err := d.JournalBatch(saved, 1); err != nil {
		t.Fatalf("lost history for the saved copy: %v", err)
	}
	if err := j.ReleaseSeed(saved); err != nil {
		t.Fatal(err)
	}
	if err := j.StopJournal(); err != nil || d.Seq() != 1 {
		t.Fatalf("could not stop the idle journal after recovery: %v", err)
	}
}

func TestIncompleteSeedInventory(t *testing.T) {
	root, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	d := batchDB(t, filepath.Join(root, "queue.db"), time.Unix(1000, 0))
	j := startJournal(t, d)
	// Two pre-link crashes. The first pin sorts before the unavailable
	// directory so an eager release would lose history on partial failure.
	if err := pinTestSeed(t, d, "first", filepath.Join(root, "seed.db")); err != nil {
		t.Fatal(err)
	}
	offline := filepath.Join(root, "offline")
	if err := os.Mkdir(offline, 0700); err != nil {
		t.Fatal(err)
	}
	if err := pinTestSeed(t, d, "second", filepath.Join(offline, "seed.db")); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(offline); err != nil {
		t.Fatal(err)
	}
	if err := j.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := d.StartJournal(); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("treated directory failure as an absent link: %v", err)
	}
	if _, err := d.w.Exec("DELETE FROM migration_seeds WHERE id='second'"); err != nil {
		t.Fatal(err)
	}
	if _, err := d.StartJournal(); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("accepted incomplete source inventory: %v", err)
	}
	if pins, err := d.SeedPins(); err != nil || !slices.Equal(pins, []string{"first", "second"}) {
		t.Fatalf("retired a pin on partial inventory: %q %v", pins, err)
	}
}

func TestSeedInventoryAcrossGenerations(t *testing.T) {
	d := batchDB(t, filepath.Join(t.TempDir(), "queue.db"), time.Unix(1000, 0))
	j := startJournal(t, d)
	first, firstPath := backupSeed(t, j)
	if _, err := d.Write(func(tx *Tx) error { return tx.Put(Settings, "first", true) }); err != nil {
		t.Fatal(err)
	}
	if err := j.Close(); err != nil {
		t.Fatal(err)
	}
	j = startJournal(t, d)
	second, _ := backupSeed(t, j) // same basename in a different directory
	if _, err := d.Write(func(tx *Tx) error { return tx.Put(Settings, "second", true) }); err != nil {
		t.Fatal(err)
	}
	if err := j.Close(); err != nil {
		t.Fatal(err)
	}
	// A readable but incorrect pin must not redirect recovery to another
	// generation, even when the new value names a real, live backup.
	replacePin := func(id string) {
		t.Helper()
		copy, err := sql.Open("sqlite", firstPath)
		if err != nil {
			t.Fatal(err)
		}
		_, err = copy.Exec("UPDATE seed_pin SET pin=?", id)
		if err := errors.Join(err, copy.Close()); err != nil {
			t.Fatal(err)
		}
	}
	replacePin(second)
	if _, err := d.StartJournal(); err == nil {
		t.Fatal("accepted a different live pin in the earlier generation")
	}
	replacePin(first)
	startJournal(t, d)
	for i, pin := range []string{first, second} {
		if _, err := d.JournalBatch(pin, uint64(i+1)); err != nil {
			t.Fatalf("lost generation %d: %v", i, err)
		}
	}
}

func TestSeedParentSync(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("directory fsync is Unix-specific")
	}
	root := t.TempDir()
	d := batchDB(t, filepath.Join(root, "queue.db"), time.Unix(1000, 0))
	j := startJournal(t, d)
	dir := filepath.Join(root, "published")
	if err := os.Mkdir(dir, 0700); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "seed.db")
	pin, err := j.backupSeed(t.Context(), path, func(from, to string) error {
		if err := os.Link(from, to); err != nil {
			return err
		}
		// Only a real parent sync strictly after link will see this error.
		return os.Rename(dir, dir+".offline")
	})
	if !errors.Is(err, os.ErrNotExist) || pin == "" {
		t.Fatalf("acknowledged seed without post-link directory sync: %q %v", pin, err)
	}
	check := func(want bool) {
		t.Helper()
		var confirmed bool
		err := d.r.QueryRow("SELECT published FROM migration_seeds WHERE id=?", pin).Scan(&confirmed)
		if err != nil || confirmed != want {
			t.Fatalf("publication confirmed=%v, want %v: %v", confirmed, want, err)
		}
	}
	check(false)
	if err := j.Close(); err != nil {
		t.Fatal(err)
	}
	// Replacing the parent with an ordinary empty directory keeps the
	// canonical path identical, even though the linked seed survived.
	if err := os.Mkdir(dir, 0700); err != nil {
		t.Fatal(err)
	}
	if _, err := d.StartJournal(); err == nil {
		t.Fatal("retired a surviving link through a replacement directory")
	}
	check(false)
	if err := os.Remove(dir); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(dir+".offline", dir); err != nil {
		t.Fatal(err)
	}
	startJournal(t, d)
	check(true)
}

func TestSeedExpiresAtPublication(t *testing.T) {
	root := t.TempDir()
	d := batchDB(t, filepath.Join(root, "queue.db"), time.Unix(1000, 0))
	j := startJournal(t, d)
	path := filepath.Join(root, "expired.db")
	var linked string
	pin, err := j.backupSeed(t.Context(), path, func(from, to string) error {
		for i := range maxSeedLag + 1 {
			if _, err := d.Write(func(tx *Tx) error { return tx.Put(Settings, "step", i) }); err != nil {
				return err
			}
		}
		if err := os.Link(from, to); err != nil {
			return err
		}
		var err error
		linked, err = SeedPin(to)
		return err
	})
	if !errors.Is(err, errPublicationExpired) || pin == "" {
		t.Fatalf("acknowledged expired publication: %q %v", pin, err)
	}
	if linked != pin {
		t.Fatalf("did not reach publication: %q", linked)
	}
	if err := j.Close(); err != nil {
		t.Fatal(err)
	}
	j = startJournal(t, d)
	if _, err := d.JournalBatch(pin, d.Seq()); err == nil {
		t.Fatal("recovered an expired pin")
	}
	fresh, err := j.BackupSeed(t.Context(), seedPaths(path))
	if err != nil || fresh == pin || j.AdvanceSeed(fresh, d.Seq()) != nil {
		t.Fatalf("could not reseed at the same path after expiry: %v", err)
	}
}

func TestExpiredLinkReplacement(t *testing.T) {
	root := t.TempDir()
	path := filepath.Join(root, "copy.db")
	d := batchDB(t, filepath.Join(root, "source.db"), time.Unix(1000, 0))
	j := startJournal(t, d)
	_, err := j.backupSeed(t.Context(), path, func(from, to string) error {
		if err := os.Link(from, to); err != nil {
			return err
		}
		id, err := SeedPin(to)
		if err != nil {
			return err
		}
		if err := d.movePin(id, nil); err != nil {
			return err
		}
		if err := os.Remove(to); err != nil {
			return err
		}
		return os.WriteFile(to, []byte("replacement"), 0600)
	})
	if !errors.Is(err, errPublicationExpired) {
		t.Fatal(err)
	}
	if data, err := os.ReadFile(path); err != nil || string(data) != "replacement" {
		t.Fatalf("expiry removed a replacement: %v", err)
	}
}

func TestInterruptedExpiryCleanup(t *testing.T) {
	const crash = 42
	now := time.Unix(1000, 0)
	if dir := os.Getenv("MYCE_TEST_EXPIRY_DIR"); dir != "" {
		d := batchDB(t, filepath.Join(filepath.Dir(dir), "source.db"), now)
		j := startJournal(t, d)
		_, err := j.publishSeed(t.Context(), seedPaths(filepath.Join(dir, "seed.db")), func(s seedStage, file string) error {
			if err := linkSeed(s, file); err != nil {
				return err
			}
			return d.movePin(s.id, nil)
		}, func(s seedStage) error {
			root, name := s.parent, filepath.Base(s.path)
			// Exchange the leaf after the last check, then crash after capture.
			if err := root.Remove(name); err != nil {
				return err
			}
			if err := root.Link("live.db", name); err != nil {
				return err
			}
			if err := captureSeed(s); err != nil {
				return err
			}
			if os.Getenv("MYCE_TEST_RELINK") != "" {
				if err := linkSeed(s, "seed.db.expired"); err != nil {
					return err
				}
			}
			os.Exit(crash)
			return nil
		})
		t.Fatalf("missed capture crash: %v", err)
	}
	for _, point := range []string{"captured", "relinked"} {
		t.Run(point, func(t *testing.T) {
			must := func(err error) {
				t.Helper()
				if err != nil {
					t.Fatal(err)
				}
			}
			dir := filepath.Join(t.TempDir(), "publication")
			must(os.Mkdir(dir, 0700))
			live := filepath.Join(dir, "live.db")
			must(os.WriteFile(live, []byte("live"), 0600))
			original, err := os.Stat(live)
			if err != nil {
				t.Fatal(err)
			}
			env := []string{"MYCE_TEST_EXPIRY_DIR=" + dir}
			if point == "relinked" {
				env = append(env, "MYCE_TEST_RELINK=1")
			}
			runCrashChild(t, "TestInterruptedExpiryCleanup", crash, env...)
			d := batchDB(t, filepath.Join(filepath.Dir(dir), "source.db"), now)
			path := filepath.Join(dir, "seed.db")
			if point == "captured" {
				if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
					t.Fatalf("capture still visible: %v", err)
				}
				stages, err := filepath.Glob(filepath.Join(dir, ".queue-seed-*"))
				if err != nil || len(stages) != 1 {
					t.Fatalf("missing private staging: %v %v", stages, err)
				}
				// Keep the private directory intact under a different parent,
				// then replace just the private directory under the real parent.
				stage := stages[0]
				moved := dir + ".original"
				oldStage := filepath.Join(moved, filepath.Base(stage))
				must(os.Rename(dir, moved))
				must(os.Mkdir(dir, 0700))
				must(os.Rename(oldStage, stage))
				if _, err := d.StartJournal(); !errors.Is(err, errSeedCleanup) {
					t.Fatalf("accepted redirected parent: %v", err)
				}
				must(os.Rename(stage, oldStage))
				must(os.Remove(dir))
				must(os.Rename(moved, dir))
				must(os.Rename(stage, stage+".saved"))
				must(os.Mkdir(stage, 0700))
				must(os.Link(live, filepath.Join(stage, "seed.db")))
				if _, err := d.StartJournal(); !errors.Is(err, errSeedCleanup) {
					t.Fatalf("accepted redirected staging: %v", err)
				}
				must(os.Remove(filepath.Join(stage, "seed.db")))
				must(os.Remove(stage))
				must(os.Rename(stage+".saved", stage))
				must(os.WriteFile(path, []byte("new"), 0600))
				if _, err := d.StartJournal(); !errors.Is(err, errSeedCleanup) || !errors.Is(err, os.ErrExist) {
					t.Fatalf("accepted a conflicting destination: %v", err)
				}
				if data, err := os.ReadFile(path); err != nil || string(data) != "new" {
					t.Fatalf("overwrote a newer destination: %v", err)
				}
				must(os.Remove(path))
			}
			j := startJournal(t, d)
			if restored, err := os.Stat(path); err != nil || !os.SameFile(original, restored) {
				t.Fatalf("lost captured replacement: %v", err)
			}
			if matches, err := filepath.Glob(filepath.Join(dir, ".queue-seed-*")); err != nil || len(matches) != 0 {
				t.Fatalf("stranded private staging: %v %v", matches, err)
			}
			if err := j.StopJournal(); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestExpiredLinkUsesRegisteredDirectory(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("Windows may deny renaming an open directory")
	}
	dir := filepath.Join(t.TempDir(), "parent")
	if err := os.Mkdir(dir, 0700); err != nil {
		t.Fatal(err)
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	if err := root.WriteFile("seed.db", []byte("expired"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := root.Link("seed.db", "seed"); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(dir, dir+".moved"); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(dir, 0700); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "seed")
	if err := os.WriteFile(path, []byte("live"), 0600); err != nil {
		t.Fatal(err)
	}
	stage := seedStage{parent: root, private: root, path: path}
	if err := stage.discardExpiredLink(captureSeed); err != nil {
		t.Fatalf("cleanup lost the registered directory: %v", err)
	}
	if _, err := root.Stat("seed"); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("original expired link survived: %v", err)
	}
	if data, err := os.ReadFile(path); err != nil || string(data) != "live" {
		t.Fatalf("cleanup disturbed the new parent: %v", err)
	}
}

func TestSeedRedirectedParent(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("creating symlinks can require elevated privileges")
	}
	const crash = 42
	now := time.Unix(1000, 0)
	if root := os.Getenv("MYCE_TEST_REDIRECT_ROOT"); root != "" {
		j := startJournal(t, batchDB(t, filepath.Join(root, "source.db"), now))
		_, err := j.backupSeed(t.Context(), filepath.Join(root, "alias", "copy.db"), func(from, to string) error {
			if err := os.Link(from, to); err != nil {
				return err
			}
			os.Exit(crash)
			return nil
		})
		t.Fatalf("missed publication crash: %v", err)
	}
	for _, redirect := range []string{"alias", "original"} {
		root := t.TempDir()
		original := filepath.Join(root, "original")
		if err := os.Mkdir(original, 0700); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(original, filepath.Join(root, "alias")); err != nil {
			t.Fatal(err)
		}
		runCrashChild(t, t.Name(), crash, "MYCE_TEST_REDIRECT_ROOT="+root)
		pin, err := SeedPin(filepath.Join(original, "copy.db"))
		if err != nil {
			t.Fatal(err)
		}
		parent := filepath.Join(root, redirect)
		if err := os.Rename(parent, parent+".aside"); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(t.TempDir(), parent); err != nil {
			t.Fatal(err)
		}
		d := batchDB(t, filepath.Join(root, "source.db"), now)
		if redirect == "original" {
			if _, err := d.StartJournal(); err == nil {
				t.Fatal("followed a redirect of the registered directory")
			}
			if err := os.Remove(parent); err != nil {
				t.Fatal(err)
			}
			if err := os.Rename(parent+".aside", parent); err != nil {
				t.Fatal(err)
			}
		}
		j := startJournal(t, d)
		if err := j.AdvanceSeed(pin, 0); err != nil {
			t.Fatalf("lost replay pin after redirect of %s: %v", redirect, err)
		}
	}
}

func TestSeedCrashAtPublication(t *testing.T) {
	const crash = 42
	now := time.Unix(1000, 0).UTC()
	if path := os.Getenv("MYCE_TEST_LINK_SOURCE"); path != "" {
		j := startJournal(t, batchDB(t, path, now))
		_, err := j.backupSeed(t.Context(), path+".seed", func(from, to string) error {
			if os.Getenv("MYCE_TEST_LINK_POINT") == "after" {
				if err := os.Link(from, to); err != nil {
					return err
				}
			}
			os.Exit(crash)
			return nil
		})
		t.Fatalf("missed link boundary: %v", err)
	}
	for _, point := range []string{"before", "after"} {
		path := filepath.Join(t.TempDir(), "queue.db")
		runCrashChild(t, t.Name(), crash, "MYCE_TEST_LINK_SOURCE="+path, "MYCE_TEST_LINK_POINT="+point)
		d := batchDB(t, path, now)
		if pins, err := d.SeedPins(); err != nil || len(pins) != 1 {
			t.Fatalf("%s link: missing committed pin: %q %v", point, pins, err)
		}
		j, err := d.StartJournal()
		if err != nil {
			t.Fatalf("%s link: recovery failed: %v", point, err)
		}
		if point == "after" {
			pin, err := SeedPin(path + ".seed")
			if err != nil {
				t.Fatal(err)
			}
			if _, err := d.Write(func(tx *Tx) error { return tx.Put(Settings, "later", true) }); err != nil {
				t.Fatal(err)
			}
			if _, err := d.JournalBatch(pin, d.Seq()); err != nil {
				t.Fatalf("lost replay pin after publication: %v", err)
			}
			if err := j.ReleaseSeed(pin); err != nil {
				t.Fatal(err)
			}
		}
		if err := j.StopJournal(); err != nil {
			t.Fatalf("%s link: orphan blocked stop: %v", point, err)
		}
	}
}

func TestJournalHandoffDrainsPublication(t *testing.T) {
	now := time.Unix(1000, 0).UTC()
	path := filepath.Join(t.TempDir(), "queue.db")
	d, other := batchDB(t, path, now), batchDB(t, path, now)
	j := startJournal(t, d)
	closed := make(chan error, 1)
	seed := filepath.Join(t.TempDir(), "seed.db")
	pin, err := j.backupSeed(t.Context(), seed, func(from, to string) error {
		// The last cursor check passed. Start handoff before the file is linked.
		go func() { closed <- j.Close() }()
		for deadline := time.Now().Add(5 * time.Second); d.migration.TryRLock(); {
			d.migration.RUnlock()
			select {
			case <-closed:
				return errors.New("owner closed during publication")
			default:
			}
			if time.Now().After(deadline) {
				return errors.New("handoff never reached backup drain")
			}
			runtime.Gosched()
		}
		for _, source := range []*DB{d, other} {
			_, err := source.StartJournal()
			if !errors.Is(err, errJournalOwner) {
				return fmt.Errorf("overlapping recovery: %v", err)
			}
		}
		return os.Link(from, to)
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := <-closed; err != nil {
		t.Fatal(err)
	}
	// The successor has only the source database.
	next, err := d.StartJournal()
	if err != nil {
		t.Fatal(err)
	}
	if !errors.Is(j.ReleaseSeed(pin), errJournalOwner) || !errors.Is(j.AdvanceSeed(pin, 0), errJournalOwner) {
		t.Fatal("retired coordinator moved a live pin")
	}
	if _, err := j.BackupSeed(t.Context(), seedPaths(seed+".late")); !errors.Is(err, errJournalOwner) {
		t.Fatalf("retired coordinator started a backup: %v", err)
	}
	if err := next.AdvanceSeed(pin, 0); err != nil {
		t.Fatalf("published seed lost its pin: %v", err)
	}
}

func TestJournalCrashAfterRelease(t *testing.T) {
	const crash = 42
	now := time.Unix(1000, 0).UTC()
	if path := os.Getenv("MYCE_TEST_RELEASE_SOURCE"); path != "" {
		source := batchDB(t, path, now)
		j := startJournal(t, source)
		pin, err := j.BackupSeed(t.Context(), seedPaths(path+".seed"))
		if err != nil {
			t.Fatal(err)
		}
		if err := j.ReleaseSeed(pin); err != nil {
			t.Fatal(err)
		}
		os.Exit(crash)
	}
	path := filepath.Join(t.TempDir(), "queue.db")
	runCrashChild(t, t.Name(), crash, "MYCE_TEST_RELEASE_SOURCE="+path)
	d := batchDB(t, path, now)
	if len(tableRows(t, d, "migration_pins")) != 1 {
		t.Fatal("crash did not leave just the journal boundary")
	}
	j, err := d.StartJournal()
	if err != nil {
		t.Fatal(err)
	}
	if err := j.StopJournal(); err != nil || len(tableRows(t, d, "migration_pins")) != 0 {
		t.Fatalf("could not stop recovered journal: %v", err)
	}
}

func TestJournalExpiresAbandonedSeed(t *testing.T) {
	now := time.Unix(1000, 0).UTC()
	path := filepath.Join(t.TempDir(), "queue.db")
	d := batchDB(t, path, now)
	j := startJournal(t, d)
	abandoned, _ := backupSeed(t, j)
	healthy, _ := backupSeed(t, j)
	for i := range maxSeedLag {
		if _, err := d.Write(func(tx *Tx) error { return tx.Put(Settings, "step", i) }); err != nil {
			t.Fatal(err)
		}
		if (i+1)%128 == 0 {
			if err := j.AdvanceSeed(healthy, d.Seq()); err != nil {
				t.Fatal(err)
			}
		}
	}
	if _, err := d.JournalBatch(abandoned, 1); err != nil {
		t.Fatalf("expired at the inclusive lag limit: %v", err)
	}
	if err := j.AdvanceSeed(abandoned, 0); err != nil {
		t.Fatal(err)
	}
	if _, err := d.ApplyBatch(prepare(t, d, "client", func(*Tx) error { return nil })); err != nil {
		t.Fatal(err)
	}
	if _, err := d.JournalBatch(healthy, 1); err == nil {
		t.Fatal("read retired history before reclamation")
	}
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	d = batchDB(t, path, now)
	j = startJournal(t, d)
	if j.AdvanceSeed(abandoned, d.Seq()) == nil || j.ReleaseSeed(abandoned) == nil {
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
	if err := j.AdvanceSeed(healthy, d.Seq()); err != nil {
		t.Fatal(err)
	}
	if len(tableRows(t, d, "migration_journal")) != 0 {
		t.Fatal("healthy seed could not retire acknowledged history")
	}
	fresh, _ := backupSeed(t, j)
	if fresh == abandoned || j.AdvanceSeed(abandoned, d.Seq()) == nil {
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
	j := startJournal(t, d)
	fast, _ := backupSeed(t, j)
	slow, _ := backupSeed(t, j)
	for i := range 3 {
		if _, err := d.Write(func(tx *Tx) error { return tx.Put(Settings, fmt.Sprint(i), true) }); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := d.ApplyBatch(prepare(t, d, "client", func(*Tx) error { return nil })); err != nil {
		t.Fatal(err)
	}
	if err := j.AdvanceSeed(fast, 4); err != nil {
		t.Fatal(err)
	}
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	d = batchDB(t, path, now)
	j = startJournal(t, d)
	if err := j.AdvanceSeed(slow, 2); err != nil {
		t.Fatal(err)
	}
	if j.StopJournal() == nil || j.AdvanceSeed(slow, 1) == nil || j.AdvanceSeed(slow, 5) == nil {
		t.Fatal("accepted early stop, stale or future acknowledgement")
	}
	for seq := uint64(1); seq <= 4; seq++ {
		if _, err := d.JournalBatch(slow, seq); (err == nil) != (seq > 2) {
			t.Fatalf("wrong history retained at %d: %v", seq, err)
		}
	}
	if err := j.ReleaseSeed(slow); err != nil {
		t.Fatal(err)
	}
	if len(tableRows(t, d, "migration_journal")) != 0 || len(tableRows(t, d, "receipts")) != 1 {
		t.Fatal("expected only the client receipt after retirement")
	}
	if err := j.ReleaseSeed(fast); err != nil {
		t.Fatal(err)
	}
	if err := j.StopJournal(); err != nil {
		t.Fatal(err)
	}
	if _, err := d.Write(func(tx *Tx) error { return tx.Put(Settings, "after", true) }); err != nil || len(tableRows(t, d, "migration_journal")) != 0 {
		t.Fatalf("journal kept growing after stop: %v", err)
	}
}

func TestPublicationRequiresCleanupRegistration(t *testing.T) {
	root := t.TempDir()
	d := batchDB(t, filepath.Join(root, "source.db"), time.Unix(1000, 0))
	j := startJournal(t, d)
	path := filepath.Join(root, "copy.db")
	if _, err := d.w.Exec(`CREATE TEMP TRIGGER fail_cleanup BEFORE INSERT ON migration_cleanup
		BEGIN SELECT RAISE(ABORT, 'registration failed'); END`); err != nil {
		t.Fatal(err)
	}
	if _, err := j.BackupSeed(t.Context(), seedPaths(path)); !errors.Is(err, errSeedCleanup) {
		t.Fatalf("published without recovery inventory: %v", err)
	}
	if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("failed registration left public file: %v", err)
	}
	if files, err := filepath.Glob(filepath.Join(root, ".queue-seed-*")); err != nil || len(files) != 0 {
		t.Fatalf("failed registration stranded staging: %v %v", files, err)
	}
	if _, err := d.w.Exec("DROP TRIGGER fail_cleanup"); err != nil {
		t.Fatal(err)
	}
	if _, err := j.BackupSeed(t.Context(), seedPaths(path)); err != nil {
		t.Fatalf("registration failure blocked retry: %v", err)
	}
}

func TestExpiryPinsPrivateDirectory(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("Windows denies directory movement during publication")
	}
	dir := t.TempDir()
	d := batchDB(t, filepath.Join(dir, "source.db"), time.Unix(1000, 0))
	j := startJournal(t, d)
	path := filepath.Join(dir, "copy.db")
	var moved, substitute string
	_, err := j.publishSeed(t.Context(), seedPaths(path), func(s seedStage, file string) error {
		moved, substitute = s.private.Name()+".original", s.private.Name()
		if err := os.Rename(substitute, moved); err != nil {
			return err
		}
		if err := os.Mkdir(substitute, 0700); err != nil {
			return err
		}
		if err := os.WriteFile(filepath.Join(substitute, file), []byte("foreign"), 0600); err != nil {
			return err
		}
		if err := linkSeed(s, file); err != nil {
			return err
		}
		if pin, err := SeedPin(path); err != nil || pin != s.id {
			t.Fatalf("published substitute: %q %v", pin, err)
		}
		return d.movePin(s.id, nil)
	}, func(s seedStage) error {
		if err := s.parent.Remove("copy.db"); err != nil {
			return err
		}
		if err := s.parent.WriteFile("copy.db", []byte("replacement"), 0600); err != nil {
			return err
		}
		return captureSeed(s)
	})
	if !errors.Is(err, errPublicationExpired) || !errors.Is(err, errSeedCleanup) {
		t.Fatalf("did not report the moved staging directory: %v", err)
	}
	if data, err := os.ReadFile(path); err != nil || string(data) != "replacement" {
		t.Fatalf("lost replacement after staging moved: %v", err)
	}
	if data, err := os.ReadFile(filepath.Join(substitute, "seed.db")); err != nil || string(data) != "foreign" {
		t.Fatalf("disturbed substitute: %v", err)
	}
	if files, err := os.ReadDir(moved); err != nil || len(files) != 0 {
		t.Fatalf("left private files in moved staging: %v %v", files, err)
	}
}

func TestFailedStagingRemoval(t *testing.T) {
	dir := t.TempDir()
	d := batchDB(t, filepath.Join(dir, "source.db"), time.Unix(1000, 0))
	j := startJournal(t, d)
	path := filepath.Join(dir, "copy.db")
	pin, err := j.publishSeed(t.Context(), seedPaths(path), func(s seedStage, file string) error {
		if err := s.private.WriteFile("unrelated", []byte("keep"), 0600); err != nil {
			return err
		}
		return linkSeed(s, file)
	}, captureSeed)
	if !errors.Is(err, errSeedCleanup) || pin == "" {
		t.Fatalf("hid failed staging removal: %q %v", pin, err)
	}
	if data, err := os.ReadFile(filepath.Join(dir, ".queue-seed-"+pin, "unrelated")); err != nil || string(data) != "keep" {
		t.Fatalf("lost unrelated file: %s %v", data, err)
	}
	if actual, err := SeedPin(path); err != nil || actual != pin {
		t.Fatalf("lost confirmed publication: %q %v", actual, err)
	}
}
