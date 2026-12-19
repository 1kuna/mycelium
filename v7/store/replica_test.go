package store

import (
	"crypto/sha256"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/internal/memberfs"
)

func seedPaths(path string) memberfs.Paths {
	return memberfs.Paths{Queue: path, Log: filepath.Join(filepath.Dir(path), "raft.db")}
}

// The sealed sequence binds both cursors on recovery.
type replicaPosition struct {
	Index, Term uint64
}

// Reopen a bound fixture without running standalone migrations.
func openReplica(path string, id ReplicaID, clock contract.Clock) (*DB, replicaPosition, error) {
	root, err := os.OpenRoot(filepath.Dir(path))
	if err != nil {
		return nil, replicaPosition{}, err
	}
	defer root.Close()
	name := filepath.Base(path)
	if err := id.Validate(); err != nil {
		return nil, replicaPosition{}, err
	}
	if clock == nil {
		return nil, replicaPosition{}, errors.New("store: replica requires a valid identity and clock")
	}
	d, err := openMemberAt(root, name, clock, replica)
	if err != nil {
		return nil, replicaPosition{}, err
	}
	custody, err := memberfs.Custody(root, "queue", name, d.seed.identity)
	if err != nil {
		return nil, replicaPosition{}, errors.Join(err, d.Close())
	}
	var p replicaPosition
	var original bool
	err = d.w.QueryRow(`SELECT idx,term,custody=? FROM raft_applied WHERE id=1 AND idx>0 AND term>0
		AND cluster=? AND member=? AND generation=? AND manifest=? AND sealed_seq=? AND seq=?`,
		custody, id.Cluster, strconv.FormatUint(id.Member, 10), id.Generation, id.Manifest[:], id.SealedSeq, d.seq).Scan(&p.Index, &p.Term, &original)
	if err == nil && !original {
		err = memberfs.CopyHold("queue")
	}
	if err != nil {
		d.Close()
		return nil, replicaPosition{}, err
	}
	return d, p, nil
}

func replicaID() ReplicaID {
	return ReplicaID{Cluster: "group", Member: 1, Generation: "first", Manifest: sha256.Sum256([]byte("manifest"))}
}

// Storage tests use a fixed identity to reopen the same copy in child
// processes. Coordinator tests exercise the real seal and issuance path.
func fixtureDigest([32]byte) [32]byte { return replicaID().Manifest }

func bindOnly(_ *os.Root, _ ReplicaID, bind func() error) error { return bind() }

func (j *Journal) bindFixture(paths memberfs.Paths, id ReplicaID) error {
	return j.bindReplica(paths, id, fixtureDigest, openSeedAt, bindOnly, (*sql.Tx).Commit)
}

func replicaSeed(t *testing.T) (*Journal, string) {
	t.Helper()
	root := t.TempDir()
	source := batchDB(t, filepath.Join(root, "source.db"), time.Unix(1000, 0))
	j := startJournal(t, source)
	path := filepath.Join(root, "copy.db")
	if _, err := j.BackupSeed(t.Context(), seedPaths(path)); err != nil {
		t.Fatal(err)
	}
	return j, path
}

func TestBoundReplicaRejectsStandaloneWrites(t *testing.T) {
	clock := contract.NewFakeClock(time.Unix(1000, 0))
	journal, path := replicaSeed(t)
	stale, err := OpenSeed(path)
	if err != nil {
		t.Fatal(err)
	}
	defer stale.Close()
	wrong := replicaID()
	wrong.Generation = ""
	if journal.bindFixture(seedPaths(path), wrong) == nil {
		t.Fatal("bound seed without a generation")
	}
	wrong = replicaID()
	wrong.Manifest = [sha256.Size]byte{}
	if journal.bindFixture(seedPaths(path), wrong) == nil {
		t.Fatal("bound seed without a manifest")
	}
	wrong = replicaID()
	wrong.SealedSeq++
	if journal.bindFixture(seedPaths(path), wrong) == nil {
		t.Fatal("accepted wrong seed sequence")
	}
	if err := journal.bindFixture(seedPaths(path), replicaID()); err != nil {
		t.Fatal(err)
	}
	if _, err := OpenSeed(path); err == nil {
		t.Fatal("reopened bound copy for unindexed replay")
	}
	if _, err := Open(path, clock); err == nil {
		t.Fatal("opened a standalone writer")
	}
	if _, _, err := openReplica(path, wrong, clock); err == nil {
		t.Fatal("reopened with another sealed sequence")
	}
	wrong = replicaID()
	wrong.Cluster = "other"
	if _, _, err := openReplica(path, wrong, clock); err == nil {
		t.Fatal("reused member across clusters")
	}
	wrong = replicaID()
	wrong.Member++
	if _, _, err := openReplica(path, wrong, clock); err == nil {
		t.Fatal("reused another member's copy")
	}
	d, pos, err := openReplica(path, replicaID(), clock)
	if err != nil || pos != (replicaPosition{1, 1}) {
		t.Fatalf("opened at %+v: %v", pos, err)
	}
	defer d.Close()
	var pinTable bool
	if err := d.r.QueryRow("SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name='seed_pin')").Scan(&pinTable); err != nil || pinTable {
		t.Fatalf("bound replica retained seed metadata: %v", err)
	}
	write := prepare(t, d, "op", func(tx *Tx) error { return tx.Put(Settings, "fact", true) })
	for _, handle := range []*DB{stale, d} {
		if _, err := handle.ApplyBatch(write); err == nil {
			t.Fatal("unindexed replay after binding")
		}
		_, journalErr := handle.StartJournal()
		if _, err := handle.Write(nil); !errors.Is(err, errSeed) || !errors.Is(journalErr, errSeed) {
			t.Fatal("opened standalone write path")
		}
	}
}

func TestInterruptedReplicaBinding(t *testing.T) {
	const crash = 42
	now := time.Unix(1000, 0)
	if root := os.Getenv("MYCE_TEST_BIND_ROOT"); root != "" {
		source := batchDB(t, filepath.Join(root, "source.db"), now)
		j := startJournal(t, source)
		path := filepath.Join(root, "copy.db")
		if _, err := j.BackupSeed(t.Context(), seedPaths(path)); err != nil {
			t.Fatal(err)
		}
		if os.Getenv("MYCE_TEST_BIND_POINT") == "released" {
			err := j.bindReplica(seedPaths(path), replicaID(), fixtureDigest, openSeedAt, bindOnly, func(*sql.Tx) error {
				os.Exit(crash)
				return nil
			})
			t.Fatalf("missed crash after release: %v", err)
		}
		if err := j.bindFixture(seedPaths(path), replicaID()); err != nil {
			t.Fatal(err)
		}
		os.Exit(crash)
	}
	for _, point := range []string{"released", "bound"} {
		root := t.TempDir()
		runCrashChild(t, t.Name(), crash, "MYCE_TEST_BIND_ROOT="+root, "MYCE_TEST_BIND_POINT="+point)
		source := batchDB(t, filepath.Join(root, "source.db"), now)
		if pins, err := source.SeedPins(); err != nil || len(pins) != 0 {
			t.Fatalf("%s: binding left an active pin: %q %v", point, pins, err)
		}
		j := startJournal(t, source)
		path := filepath.Join(root, "copy.db")
		id := replicaID()
		if point == "released" {
			if _, err := SeedPin(path); err != nil {
				t.Fatalf("binding committed ahead of source release: %v", err)
			}
			if j.bindFixture(seedPaths(path), replicaID()) == nil {
				t.Fatal("bound a retired seed on retry")
			}
			_, path = backupSeed(t, j)
			if err := j.bindFixture(seedPaths(path), id); !errors.Is(err, ErrMemberSpent) {
				t.Fatalf("reissued identity after interrupted binding: %v", err)
			}
			id.Member++
			if err := j.bindFixture(seedPaths(path), id); !errors.Is(err, ErrMemberSpent) {
				t.Fatalf("reissued generation after interrupted binding: %v", err)
			}
			id.Generation = "replacement"
			if err := j.bindFixture(seedPaths(path), id); err != nil {
				t.Fatal(err)
			}
		}
		if err := j.StopJournal(); err != nil {
			t.Fatal(err)
		}
		replica, pos, err := openReplica(path, id, contract.NewFakeClock(now))
		if err != nil || pos != (replicaPosition{1, 1}) {
			t.Fatalf("%s: restart at %+v: %v", point, pos, err)
		}
		replica.Close()
	}
}

func TestReplicaBindingRequiresPublication(t *testing.T) {
	j, path := replicaSeed(t)
	pin, err := SeedPin(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := j.Close(); err != nil {
		t.Fatal(err)
	}
	if err := j.bindFixture(seedPaths(path), replicaID()); !errors.Is(err, errJournalOwner) {
		t.Fatalf("retired owner attempted binding: %v", err)
	}
	j = startJournal(t, j.db)
	alias := path + ".other"
	if err := os.Link(path, alias); err != nil {
		t.Fatal(err)
	}
	if j.bindFixture(seedPaths(alias), replicaID()) == nil {
		t.Fatal("bound through an unregistered name")
	}
	if runtime.GOOS != "windows" {
		if err := os.Remove(path); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(alias, path); err != nil {
			t.Fatal(err)
		}
		if j.bindFixture(seedPaths(path), replicaID()) == nil {
			t.Fatal("followed a substituted seed symlink")
		}
		if err := os.Remove(path); err != nil {
			t.Fatal(err)
		}
		if err := os.Link(alias, path); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.Remove(alias); err != nil {
		t.Fatal(err)
	}
	if _, err := j.db.w.Exec("UPDATE migration_seeds SET published=0 WHERE id=?", pin); err != nil {
		t.Fatal(err)
	}
	var hold *memberfs.BootstrapHold
	if err := j.bindFixture(seedPaths(path), replicaID()); !errors.Is(err, errPublicationExpired) ||
		!errors.As(err, &hold) || !strings.Contains(hold.Hold.Next, "fresh backup") {
		t.Fatalf("missing unconfirmed publication hold: %v", err)
	}
	if err := j.Close(); err != nil {
		t.Fatal(err)
	}
	j = startJournal(t, j.db)
	if _, err := j.db.Write(func(tx *Tx) error { return tx.Put(Settings, "later", true) }); err != nil {
		t.Fatal(err)
	}
	if j.bindFixture(seedPaths(path), replicaID()) == nil {
		t.Fatal("bound behind the source sequence")
	}
	if _, err := j.db.JournalBatch(pin, 1); err != nil {
		t.Fatalf("failed binding lost replay history: %v", err)
	}
}

func TestBindingWaitsForCleanup(t *testing.T) {
	dir := t.TempDir()
	now := time.Unix(1000, 0)
	dbPath := filepath.Join(dir, "source.db")
	d := batchDB(t, dbPath, now)
	j := startJournal(t, d)
	if _, err := d.w.Exec(`CREATE TEMP TRIGGER hold_cleanup BEFORE DELETE ON migration_cleanup
		BEGIN SELECT RAISE(ABORT, 'cleanup interrupted'); END`); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "seed.db")
	pin, err := j.BackupSeed(t.Context(), seedPaths(path))
	if !errors.Is(err, errSeedCleanup) || pin == "" {
		t.Fatalf("missed interrupted cleanup: %q %v", pin, err)
	}
	var published bool
	if err := d.r.QueryRow("SELECT published FROM migration_seeds WHERE id=?", pin).Scan(&published); err != nil || !published {
		t.Fatalf("cleanup did not fail after confirmation: %v", err)
	}
	var hold *memberfs.BootstrapHold
	if err := j.bindFixture(seedPaths(path), replicaID()); !errors.Is(err, errSeedCleanup) ||
		!errors.As(err, &hold) || !strings.Contains(hold.Hold.Next, "finish cleanup") {
		t.Fatalf("missing pending cleanup hold: %v", err)
	}
	if err := j.AdvanceSeed(pin, 0); err != nil {
		t.Fatalf("refusal spent the live pin: %v", err)
	}
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	d = batchDB(t, dbPath, now)
	j = startJournal(t, d)
	if err := j.bindFixture(seedPaths(path), replicaID()); err != nil {
		t.Fatalf("cleanup did not unblock binding: %v", err)
	}
	if err := j.Close(); err != nil {
		t.Fatal(err)
	}
	startJournal(t, d)
	replica, _, err := openReplica(path, replicaID(), contract.NewFakeClock(now))
	if err != nil {
		t.Fatalf("recovery lost the bound replica: %v", err)
	}
	replica.Close()
}

func TestBindingDirectorySwapAtOpen(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("Windows denies rename of locked SQLite ancestors")
	}
	source := batchDB(t, filepath.Join(t.TempDir(), "source.db"), time.Unix(1000, 0))
	j := startJournal(t, source)
	pin, path := backupSeed(t, j)
	dir := filepath.Dir(path)
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	openAfterSwap := func(root *os.Root, name string) (*DB, error) {
		if err := os.Rename(dir, dir+".original"); err != nil {
			t.Fatal(err)
		}
		if err := os.Mkdir(dir, 0700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, data, 0600); err != nil {
			t.Fatal(err)
		}
		if actual, err := SeedPin(path); err != nil || actual != pin {
			t.Fatalf("replacement must be a valid matching seed: %q %v", actual, err)
		}
		d, err := openSeedAt(root, name)
		if err != nil {
			t.Fatal(err)
		}
		assertSQLiteFile(t, d, filepath.Join(dir+".original", name))
		return d, nil
	}
	if err := j.bindReplica(seedPaths(path), replicaID(), fixtureDigest, openAfterSwap, bindOnly, (*sql.Tx).Commit); !errors.Is(err, errSeedDirectory) {
		t.Fatalf("accepted a swapped publication directory: %v", err)
	}
	if err := j.AdvanceSeed(pin, 0); err != nil {
		t.Fatalf("spent pin through replacement: %v", err)
	}
	if err := os.Rename(dir, dir+".replacement"); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(dir+".original", dir); err != nil {
		t.Fatal(err)
	}
	if err := j.bindFixture(seedPaths(path), replicaID()); err != nil {
		t.Fatalf("cannot bind restored seed: %v", err)
	}
}

func assertSQLiteFile(t *testing.T, d *DB, path string) {
	t.Helper()
	var opened string
	if err := d.w.QueryRow("SELECT file FROM pragma_database_list WHERE name='main'").Scan(&opened); err != nil {
		t.Fatal(err)
	}
	original, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	actual, err := os.Stat(opened)
	if err != nil || !os.SameFile(actual, original) {
		t.Fatalf("SQLite resolved the replacement: %v", err)
	}
}

func TestSeedSQLiteKeepsDirectory(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("Windows denies rename of locked SQLite ancestors")
	}
	d := batchDB(t, filepath.Join(t.TempDir(), "source.db"), time.Unix(1000, 0))
	j := startJournal(t, d)
	pin, path := backupSeed(t, j)
	dir := filepath.Dir(path)
	root, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	seed, err := OpenSeed(path)
	if err != nil {
		t.Fatal(err)
	}
	defer seed.Close()
	if err := os.Rename(dir, dir+".original"); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(dir, 0700); err != nil {
		t.Fatal(err)
	}
	assertSQLiteFile(t, seed, filepath.Join(dir+".original", filepath.Base(path)))
	if actual, err := seedPinAt(root, filepath.Base(path)); err != nil || actual != pin {
		t.Fatalf("lost pin after directory exchange: %q %v", actual, err)
	}
	if _, err := d.Write(func(tx *Tx) error { return tx.Put(Settings, "live", true) }); err != nil {
		t.Fatal(err)
	}
	data, err := d.JournalBatch(pin, 1)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := seed.ApplyBatch(data); err != nil {
		t.Fatal(err)
	}
	if files, err := os.ReadDir(dir); err != nil || len(files) != 0 {
		t.Fatalf("SQLite created sidecars in the replacement: %v %v", files, err)
	}
}

func TestReplicaIdentityLimit(t *testing.T) {
	j, path := replicaSeed(t)
	id := replicaID()
	id.Generation = strings.Repeat("g", MaxIdentityBytes+1)
	if err := j.bindFixture(seedPaths(path), id); !errors.Is(err, ErrIdentityLimit) {
		t.Fatalf("lost bind limit cause: %v", err)
	}
	if _, _, err := openReplica(path, id, contract.NewFakeClock(time.Unix(1000, 0))); !errors.Is(err, ErrIdentityLimit) {
		t.Fatalf("lost open limit cause: %v", err)
	}
}

func TestSeedRequiresBothRoots(t *testing.T) {
	source := batchDB(t, filepath.Join(t.TempDir(), "source.db"), time.Unix(1000, 0))
	journal := startJournal(t, source)
	queue, log := t.TempDir(), filepath.Join(t.TempDir(), "log")
	paths := memberfs.Paths{Queue: filepath.Join(queue, "queue.db"), Log: filepath.Join(log, "raft.db")}
	requireHold := func(err error, step string) {
		t.Helper()
		var hold *memberfs.BootstrapHold
		if !errors.As(err, &hold) || !errors.Is(err, os.ErrNotExist) || !strings.Contains(hold.Hold.Detail, fmt.Sprintf("%q", log)) {
			t.Fatalf("%s ignored unavailable log root: %v", step, err)
		}
	}
	_, err := journal.BackupSeed(t.Context(), paths)
	requireHold(err, "publication")
	if entries, err := os.ReadDir(queue); err != nil || len(entries) != 0 {
		t.Fatalf("staged before log probe: %v %v", entries, err)
	}
	if err := os.Mkdir(log, 0700); err != nil {
		t.Fatal(err)
	}
	pin, err := journal.BackupSeed(t.Context(), paths)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(log, log+".offline"); err != nil {
		t.Fatal(err)
	}
	requireHold(journal.bindFixture(paths, replicaID()), "binding")
	if pins, err := source.SeedPins(); err != nil || len(pins) != 1 || pins[0] != pin {
		t.Fatalf("failed preflight retired pin: %v %v", pins, err)
	}
	if got, err := SeedPin(paths.Queue); err != nil || got != pin {
		t.Fatalf("failed preflight consumed seed: %q %v", got, err)
	}
	if err := os.Rename(log+".offline", log); err != nil {
		t.Fatal(err)
	}
	if err := journal.bindFixture(paths, replicaID()); err != nil {
		t.Fatal(err)
	}
}

func TestSeedOpenRequiresExistingFile(t *testing.T) {
	parent := t.TempDir()
	dir, err := os.OpenRoot(parent)
	if err != nil {
		t.Fatal(err)
	}
	defer dir.Close()
	if _, err := seedFileAt(dir, "seed.db"); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("missing file bypassed SQLite registration: %v", err)
	}
	path := filepath.Join(parent, "seed.db")
	if _, err := OpenSeed(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("opened missing public seed: %v", err)
	}
	source := batchDB(t, filepath.Join(t.TempDir(), "source.db"), time.Unix(1000, 0))
	j := startJournal(t, source)
	if _, err := j.BackupSeed(t.Context(), seedPaths(path)); err != nil {
		t.Fatal(err)
	}
	first, err := OpenSeed(path)
	if err != nil {
		t.Fatal(err)
	}
	defer first.Close()
	second, err := OpenSeed(path)
	if err != nil {
		t.Fatal(err)
	}
	defer second.Close()
	if first.seed != second.seed {
		t.Fatal("published seed opened outside the directory registry")
	}
}

func TestBindingRechecksBothRoots(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("Windows denies rename of locked SQLite ancestors")
	}
	for _, role := range []string{"log", "queue"} {
		t.Run(role, func(t *testing.T) {
			source := batchDB(t, filepath.Join(t.TempDir(), "source.db"), time.Unix(1000, 0))
			j := startJournal(t, source)
			queue, log := t.TempDir(), t.TempDir()
			paths := memberfs.Paths{Queue: filepath.Join(queue, "seed.db"), Log: filepath.Join(log, "raft.db")}
			pin, err := j.BackupSeed(t.Context(), paths)
			if err != nil {
				t.Fatal(err)
			}
			dir := log
			if role == "queue" {
				dir = queue
			}
			swap := func(root *os.Root, name string) (*DB, error) {
				if err := os.Rename(dir, dir+".original"); err != nil {
					t.Fatal(err)
				}
				if err := os.Mkdir(dir, 0700); err != nil {
					t.Fatal(err)
				}
				// A file identity check alone would accept the same inode
				// reached through the replacement directory.
				if role == "queue" {
					if err := os.Link(filepath.Join(dir+".original", name), paths.Queue); err != nil {
						t.Fatal(err)
					}
				}
				return openSeedAt(root, name)
			}
			err = j.bindReplica(paths, replicaID(), fixtureDigest, swap, bindOnly, (*sql.Tx).Commit)
			var hold *memberfs.BootstrapHold
			if !errors.Is(err, errSeedDirectory) || !errors.As(err, &hold) || !strings.Contains(hold.Hold.Detail, role+" directory") {
				t.Fatalf("missed replaced %s root before retirement: %v", role, err)
			}
			if err := j.AdvanceSeed(pin, 0); err != nil {
				t.Fatalf("retired pin after %s exchange: %v", role, err)
			}
			if err := os.Rename(dir, dir+".replacement"); err != nil {
				t.Fatal(err)
			}
			if err := os.Rename(dir+".original", dir); err != nil {
				t.Fatal(err)
			}
			if err := j.bindFixture(paths, replicaID()); err != nil {
				t.Fatalf("failed to bind after restoring %s: %v", role, err)
			}
		})
	}
}
