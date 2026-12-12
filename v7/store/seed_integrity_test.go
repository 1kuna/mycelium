package store

import (
	"bytes"
	"database/sql"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"mycelium/v7/internal/memberfs"

	"modernc.org/sqlite"
)

func TestSeedWithoutCustodyRequiresFreshBackup(t *testing.T) {
	_, path := replicaSeed(t)
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	_, err = db.Exec("ALTER TABLE seed_pin DROP COLUMN custody")
	if err := errors.Join(err, db.Close()); err != nil {
		t.Fatal(err)
	}
	seed, err := OpenSeed(path)
	if seed != nil {
		seed.Close()
	}
	var hold *memberfs.BootstrapHold
	if !errors.As(err, &hold) || !strings.Contains(hold.Hold.Next, "fresh backup") {
		t.Fatalf("missing seed custody recovery hold: %v", err)
	}
}

func TestBindingRequiresRegisteredDirectory(t *testing.T) {
	source := batchDB(t, filepath.Join(t.TempDir(), "source.db"), time.Unix(1000, 0))
	j := startJournal(t, source)
	pin, path := backupSeed(t, j)
	dir := filepath.Dir(path)
	if err := os.Rename(dir, dir+".original"); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(dir, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.Link(filepath.Join(dir+".original", filepath.Base(path)), path); err != nil {
		t.Fatal(err)
	}
	if j.bindFixture(seedPaths(path), replicaID()) == nil {
		t.Fatal("bound through an unregistered directory")
	}
	if err := j.AdvanceSeed(pin, 0); err != nil {
		t.Fatalf("directory mismatch spent the pin: %v", err)
	}
}

func TestSeedIntegrityBeforeRecovery(t *testing.T) {
	for _, tc := range []struct {
		name, damage, want string
	}{
		{"data", "UPDATE files SET data=x'00'", "seed row checksum mismatch"},
		{"class", "UPDATE files SET seen=CAST(seen AS TEXT)", "seed row checksum mismatch"},
		{"counter", "UPDATE sqlite_sequence SET seq=seq+1", "seed row checksum mismatch"},
		{"schema", "DROP INDEX files_seen", "seed row checksum mismatch"},
		{"structure", "PRAGMA ignore_check_constraints=ON; INSERT INTO seed_pin SELECT 2,pin,checksum,custody FROM seed_pin", "seed integrity check"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := t.TempDir()
			d := batchDB(t, filepath.Join(root, "source.db"), time.Unix(1000, 0))
			if _, err := d.Write(func(tx *Tx) error {
				if err := tx.Put(Files, "payload", true, int64(42)); err != nil {
					return err
				}
				_, err := tx.Append(Logs, "retained", "job", int64(1))
				return err
			}); err != nil {
				t.Fatal(err)
			}
			j := startJournal(t, d)
			pin, path := backupSeed(t, j)
			if err := pinTestSeed(t, d, "orphan", filepath.Join(root, "absent.db")); err != nil {
				t.Fatal(err)
			}
			if err := j.Close(); err != nil {
				t.Fatal(err)
			}
			copy, err := sql.Open("sqlite", path)
			if err != nil {
				t.Fatal(err)
			}
			defer copy.Close()
			if _, err := copy.Exec(tc.damage); err != nil {
				t.Fatal(err)
			}
			var actual string
			if err := copy.QueryRow("SELECT pin FROM seed_pin WHERE singleton=1").Scan(&actual); err != nil || actual != pin {
				t.Fatalf("damage must leave the marker readable: %v", err)
			}
			if _, err := d.StartJournal(); err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("missed %s corruption during recovery: %v", tc.name, err)
			}
			if pins, err := d.SeedPins(); err != nil || len(pins) != 2 || !slices.Contains(pins, pin) {
				t.Fatalf("changed pins before checking seed contents: %q %v", pins, err)
			}
			if seed, err := OpenSeed(path); err == nil {
				seed.Close()
				t.Fatal("opened a damaged seed for replay")
			}
		})
	}
}

func TestIncompleteSeedFile(t *testing.T) {
	for _, damage := range []string{"missing-marker", "truncated"} {
		t.Run(damage, func(t *testing.T) {
			root := t.TempDir()
			d := batchDB(t, filepath.Join(root, "source.db"), time.Unix(1000, 0))
			j := startJournal(t, d)
			pin, path := backupSeed(t, j)
			if err := pinTestSeed(t, d, "orphan", filepath.Join(root, "absent.db")); err != nil {
				t.Fatal(err)
			}
			if err := j.Close(); err != nil {
				t.Fatal(err)
			}
			if damage == "missing-marker" {
				db, err := sql.Open("sqlite", path)
				if err != nil {
					t.Fatal(err)
				}
				_, err = db.Exec("DELETE FROM seed_pin")
				if err := errors.Join(err, db.Close()); err != nil {
					t.Fatal(err)
				}
			} else {
				// Keep the SQLite header and application ID, lose the tail.
				info, err := os.Stat(path)
				if err != nil {
					t.Fatal(err)
				}
				if err := os.Truncate(path, info.Size()/2); err != nil {
					t.Fatal(err)
				}
			}
			_, err := d.StartJournal()
			var corrupt *sqlite.Error
			if damage == "missing-marker" && !errors.Is(err, sql.ErrNoRows) {
				t.Fatalf("missing marker did not stop recovery: %v", err)
			}
			if damage == "truncated" && !errors.As(err, &corrupt) {
				t.Fatalf("truncated image did not stop recovery: %v", err)
			}
			if pins, err := d.SeedPins(); err != nil || len(pins) != 2 || !slices.Contains(pins, pin) {
				t.Fatalf("retired pins on incomplete inventory: %q %v", pins, err)
			}
			if seed, err := OpenSeed(path); err == nil {
				seed.Close()
				t.Fatal("opened an incomplete seed for replay")
			}
		})
	}
}

func TestSeedIntegrityAcrossReplay(t *testing.T) {
	root := t.TempDir()
	source := batchDB(t, filepath.Join(root, "source.db"), time.Unix(1000, 0))
	j := startJournal(t, source)
	pin, path := backupSeed(t, j)
	seed, err := OpenSeed(path)
	if err != nil {
		t.Fatal(err)
	}
	defer seed.Close()
	if _, err := source.Write(func(tx *Tx) error {
		return tx.Put(Settings, "key", true)
	}); err != nil {
		t.Fatal(err)
	}
	batch := prepare(t, source, "client", func(tx *Tx) error {
		if err := tx.Put(Settings, "key", false); err != nil {
			return err
		}
		if err := tx.Delete(Settings, "key"); err != nil {
			return err
		}
		_, err := tx.Append(Logs, "log", "job", int64(2))
		return err
	})
	if _, err := source.ApplyBatch(batch); err != nil {
		t.Fatal(err)
	}
	for seq := uint64(1); seq <= source.Seq(); seq++ {
		data, err := source.JournalBatch(pin, seq)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := seed.ApplyBatch(data); err != nil {
			t.Fatal(err)
		}
		if err := j.AdvanceSeed(pin, seq); err != nil {
			t.Fatal(err)
		}
		if err := j.Close(); err != nil {
			t.Fatal(err)
		}
		j, err = source.StartJournal()
		if err != nil {
			t.Fatalf("could not verify replay at %d: %v", seq, err)
		}
	}
	id := replicaID()
	id.SealedSeq = source.Seq()
	if err := j.bindFixture(seedPaths(path), id); err != nil {
		t.Fatalf("verified replay failed to bind: %v", err)
	}
}

func TestSeedIndexDamage(t *testing.T) {
	const value = "indexed-value"
	d := batchDB(t, filepath.Join(t.TempDir(), "source.db"), time.Unix(1000, 0))
	if _, err := d.Write(func(tx *Tx) error { return tx.Put(Files, "blob", true, value) }); err != nil {
		t.Fatal(err)
	}
	j := startJournal(t, d)
	_, path := backupSeed(t, j)
	if err := j.Close(); err != nil {
		t.Fatal(err)
	}
	// Damage just the duplicate key on the index page. All table rows,
	// the schema, and the stored checksum remain byte-for-byte correct.
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	var page, size int
	err = db.QueryRow(`SELECT rootpage,page_size FROM sqlite_schema,pragma_page_size
		WHERE name='files_seen'`).Scan(&page, &size)
	if closeErr := db.Close(); err != nil || closeErr != nil {
		t.Fatalf("locate index page: %v %v", err, closeErr)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	index := data[(page-1)*size : page*size]
	offset := bytes.Index(index, []byte(value))
	if offset < 0 {
		t.Fatal("index key missing from fixture")
	}
	index[offset] ^= 1
	if err := os.WriteFile(path, data, 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := d.StartJournal(); err == nil || !strings.Contains(err.Error(), "seed integrity check") {
		t.Fatalf("missed damaged index during recovery: %v", err)
	}
}

func TestBindingChecksSourceContents(t *testing.T) {
	root := t.TempDir()
	now := time.Unix(1000, 0)
	source := batchDB(t, filepath.Join(root, "source.db"), now)
	other := batchDB(t, filepath.Join(root, "another.db"), now)
	j := startJournal(t, source)
	pin, path := backupSeed(t, j)
	seed, err := OpenSeed(path)
	if err != nil {
		t.Fatal(err)
	}
	defer seed.Close()
	// A valid but foreign batch produces a consistent local checksum and
	// the right sequence. Only the independent source comparison can fail.
	if _, err := source.Write(func(tx *Tx) error { return tx.Put(Settings, "key", true) }); err != nil {
		t.Fatal(err)
	}
	data := prepare(t, other, "foreign", func(tx *Tx) error { return tx.Put(Settings, "key", false) })
	if _, err := seed.ApplyBatch(data); err != nil {
		t.Fatal(err)
	}
	if actual, err := SeedPin(path); err != nil || actual != pin {
		t.Fatalf("foreign batch failed local verification: %v", err)
	}
	id := replicaID()
	id.SealedSeq = source.Seq()
	if err := j.bindFixture(seedPaths(path), id); err == nil || !strings.Contains(err.Error(), "differs from sealed source") {
		t.Fatalf("accepted divergent seed at matching sequence: %v", err)
	}
	if _, err := source.JournalBatch(pin, 1); err != nil {
		t.Fatalf("failed seal released the pin: %v", err)
	}
}
