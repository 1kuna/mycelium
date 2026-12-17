package shared

import (
	"bytes"
	"crypto/sha256"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/internal/memberfs"
	"mycelium/v7/store"

	"go.etcd.io/raft/v3"
	pb "go.etcd.io/raft/v3/raftpb"
	"modernc.org/sqlite"

	"mycelium/v7/internal/testhost"
)

func testReplicaID(member uint64) store.ReplicaID {
	return store.ReplicaID{Cluster: "test", Member: member, Generation: "first", Manifest: sha256.Sum256([]byte("manifest"))}
}

func logPaths(path string) memberfs.Paths {
	return memberfs.Paths{Log: path, Queue: filepath.Join(filepath.Dir(path), "queue.db")}
}

// Log-only tests supply their own state machine and inject crash points
// without binding a queue.
func openLog(path string, id store.ReplicaID) (*logStore, error) {
	root, err := os.OpenRoot(filepath.Dir(path))
	if err != nil {
		return nil, err
	}
	defer root.Close()
	return openCommandLog(root, filepath.Base(path), id)
}

func bootstrapLog(paths memberfs.Paths, id store.ReplicaID, conf pb.ConfState) error {
	return bootstrap(paths, id, conf, (*os.File).Sync)
}

func bootstrap(paths memberfs.Paths, id store.ReplicaID, conf pb.ConfState, sync func(*os.File) error) error {
	return bootstrapWith(paths, id, conf, sync, memberfs.MarkAttempt)
}

func bootstrapWith(paths memberfs.Paths, id store.ReplicaID, conf pb.ConfState, sync func(*os.File) error, mark func(*os.File, string) error) error {
	if err := validateConfig(id, conf); err != nil {
		return errors.Join(ErrInvalidBootstrap, err)
	}
	roots, err := paths.Open()
	if err != nil {
		return err
	}
	defer roots.Close()
	return withBootstrapLock(roots.Log, filepath.Base(paths.Log), sync, func(stage logStage) error {
		return stage.publish(id, conf, sync, mark, func() error { return nil })
	})
}

func TestInterruptedReseed(t *testing.T) {
	const crash = 42
	id := testReplicaID(2)
	conf := pb.ConfState{Voters: []uint64{1, 2, 3}, Learners: []uint64{4, 5}}
	if path := os.Getenv("MYCE_TEST_RESEED"); path != "" {
		// SQLite has opened the exclusively created file, before the
		// transaction that installs the membership and hard state.
		sqlite.RegisterConnectionHook(func(sqlite.ExecQuerierContext, string) error {
			os.Exit(crash)
			return nil
		})
		t.Fatalf("missed exclusive creation: %v", bootstrapLog(logPaths(path), id, conf))
	}
	root := t.TempDir()
	dir := filepath.Join(root, "2")
	if err := os.Mkdir(dir, 0700); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "raft.db")
	cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestInterruptedReseed$")
	cmd.Env = append(os.Environ(), "MYCE_TEST_RESEED="+path)
	testhost.InheritSlot(cmd)
	output, err := cmd.CombinedOutput()
	var exit *exec.ExitError
	if !errors.As(err, &exit) || exit.ExitCode() != crash {
		t.Fatalf("bootstrap child: %v %s", err, output)
	}
	if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("torn log became visible: %v", err)
	}
	// Hold the torn inode independently while retry reclaims staging.
	torn := filepath.Join(dir, "torn.db")
	if err := os.Link(path+".witness", torn); err != nil {
		t.Fatal(err)
	}
	original, err := os.Stat(torn)
	if err != nil {
		t.Fatal(err)
	}
	if err := bootstrapLog(logPaths(path), id, conf); err != nil {
		t.Fatal(err)
	}
	fresh, err := os.Stat(path)
	if err != nil || os.SameFile(original, fresh) {
		t.Fatalf("retry reused interrupted log: %v", err)
	}
	if log, err := openLog(torn, id); !errors.Is(err, ErrInvalidBootstrap) {
		if log != nil {
			log.db.Close()
		}
		t.Fatalf("torn log did not fail bootstrap validation: %v", err)
	}
	if err := bootstrapLog(logPaths(path), id, conf); !errors.Is(err, os.ErrExist) {
		t.Fatalf("replaced a published generation: %v", err)
	}

	member := openRehearsalMember(t, path, id.Member)
	g := newAsyncPairFrom(t, newRehearsalMember(t, 1), member)
	g.elect()
	c := g.call(g.ctx)
	g.check(g.a.admit(c))
	g.until(func() bool { return len(c.done) > 0 && g.b.applied.Index == 3 })
	g.check((<-c.done).err)
	if g.b.bootState.rejoining || g.b.bootState.incarnation != 1 || g.a.applied != g.b.applied {
		t.Fatal("reclaimed member did not probe, join and apply the first command")
	}
}

func TestBootstrapSyncCrash(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("directory fsync is Unix-specific")
	}
	const crash = 42
	id := testReplicaID(1)
	conf := pb.ConfState{Voters: []uint64{1, 2, 3}}
	if path := os.Getenv("MYCE_TEST_LOG_SYNC"); path != "" {
		step := 0
		err := bootstrap(logPaths(path), id, conf, func(f *os.File) error {
			step++
			info, err := f.Stat()
			cleanup := os.Getenv("MYCE_TEST_LOG_STEP") == "cleanup"
			if err != nil || info.IsDir() != (step > 1 || cleanup) {
				t.Fatalf("unexpected sync %d: %v", step, err)
			}
			if err := f.Sync(); err != nil {
				return err
			}
			if cleanup || fmt.Sprint(step) == os.Getenv("MYCE_TEST_LOG_STEP") {
				os.Exit(crash)
			}
			return nil
		})
		t.Fatalf("missed sync boundary: %v", err)
	}
	for step := 1; step <= 4; step++ {
		path := filepath.Join(t.TempDir(), "raft.db")
		cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestBootstrapSyncCrash$")
		cmd.Env = append(os.Environ(), "MYCE_TEST_LOG_SYNC="+path, fmt.Sprintf("MYCE_TEST_LOG_STEP=%d", step))
		testhost.InheritSlot(cmd)
		out, err := cmd.CombinedOutput()
		var exit *exec.ExitError
		if !errors.As(err, &exit) || exit.ExitCode() != crash {
			t.Fatalf("missed sync %d: %v %s", step, err, out)
		}
		pending, err := filepath.Glob(path + ".pending-*")
		if err != nil || len(pending) > 1 || (len(pending) == 1) != (step < 4) {
			t.Fatalf("wrong staging at sync %d: %v %v", step, pending, err)
		}
		for suffix, present := range map[string]bool{"": step > 1, ".witness": step < 3} {
			if _, err := os.Stat(path + suffix); (present && err != nil) || (!present && !errors.Is(err, os.ErrNotExist)) {
				t.Fatalf("wrong publication at sync %d for %q: %v", step, suffix, err)
			}
		}
		if step == 1 {
			// The log never reached its public name. Kill recovery again
			// just after it unlinks the abandoned witness.
			retry := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestBootstrapSyncCrash$")
			retry.Env = append(os.Environ(), "MYCE_TEST_LOG_SYNC="+path, "MYCE_TEST_LOG_STEP=cleanup")
			testhost.InheritSlot(retry)
			out, err := retry.CombinedOutput()
			if !errors.As(err, &exit) || exit.ExitCode() != crash {
				t.Fatalf("missed recovery unlink: %v %s", err, out)
			}
			if _, err := os.Stat(path + ".witness"); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("witness survived first unlink: %v", err)
			}
			if _, err := os.Stat(pending[0]); err != nil {
				t.Fatalf("lost attempt proof before second unlink: %v", err)
			}
		}
		err = bootstrapLog(logPaths(path), id, conf)
		if (step == 1 && err != nil) || (step > 1 && !errors.Is(err, os.ErrExist)) {
			t.Fatalf("retry at sync %d: %v", step, err)
		}
		for _, file := range append(pending, path+".witness") {
			if _, err := os.Stat(file); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("staging survived retry: %v", err)
			}
		}
		log, err := openLog(path, id)
		if err != nil {
			t.Fatal(err)
		}
		if err := log.db.Close(); err != nil {
			t.Fatal(err)
		}
	}
}

func TestBootstrapParentSwap(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("Windows may deny directory movement")
	}
	dir := filepath.Join(t.TempDir(), "voter")
	if err := os.Mkdir(dir, 0700); err != nil {
		t.Fatal(err)
	}
	original, err := os.Stat(dir)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "raft.db")
	id := testReplicaID(1)
	conf := pb.ConfState{Voters: []uint64{1, 2, 3}}
	err = bootstrap(logPaths(path), id, conf, func(f *os.File) error {
		info, err := f.Stat()
		if err != nil {
			return err
		}
		if info.IsDir() {
			if !os.SameFile(info, original) {
				t.Fatal("synced replacement directory")
			}
			return f.Sync()
		}
		if err := os.Rename(dir, dir+".moved"); err != nil {
			return err
		}
		if err := os.Mkdir(dir, 0700); err != nil {
			return err
		}
		return f.Sync()
	})
	if err != nil {
		t.Fatalf("lost pinned directory: %v", err)
	}
	if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("published into replacement directory: %v", err)
	}
	if _, err := os.Stat(filepath.Join(dir+".moved", "raft.db")); err != nil {
		t.Fatalf("lost original publication: %v", err)
	}
	for _, suffix := range []string{".pending-foreign", ".witness"} {
		if err := os.WriteFile(path+suffix, []byte("foreign"), 0600); err != nil {
			t.Fatal(err)
		}
	}
	if err := bootstrapLog(logPaths(path), id, conf); !errors.Is(err, ErrInvalidBootstrap) {
		t.Fatalf("reclaimed unrelated files: %v", err)
	}
	for _, suffix := range []string{".pending-foreign", ".witness"} {
		if data, err := os.ReadFile(path + suffix); err != nil || string(data) != "foreign" {
			t.Fatalf("lost foreign file: %v", err)
		}
	}
}

func TestCommandLogRejectsCopiedMember(t *testing.T) {
	id := testReplicaID(2)
	path := filepath.Join(t.TempDir(), "raft.db")
	if err := bootstrapLog(logPaths(path), id, pb.ConfState{Voters: []uint64{1, 2, 3}}); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	copyPath := filepath.Join(t.TempDir(), "raft.db")
	if err := os.WriteFile(copyPath, data, 0600); err != nil {
		t.Fatal(err)
	}
	log, err := openLog(copyPath, id)
	if log != nil {
		log.db.Close()
	}
	var hold *memberfs.BootstrapHold
	if !errors.Is(err, memberfs.ErrMemberCopy) || !errors.As(err, &hold) ||
		hold.Hold.Code != contract.ReasonCustodyUnconfirmed || !strings.Contains(hold.Hold.Detail, "log database") ||
		!strings.Contains(hold.Hold.Next, "Quarantine") {
		t.Fatalf("missing copied log hold: %v", err)
	}
	log, err = openLog(path, id)
	if err != nil {
		t.Fatal(err)
	}
	log.db.Close()
}

func staleWALAlias(t *testing.T, path string) (alias string, original []byte) {
	t.Helper()
	// Save a real committed WAL frame, then checkpoint a newer
	// version of the same page into the original database.
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	if _, err := db.Exec("PRAGMA journal_mode=WAL; PRAGMA wal_autocheckpoint=0; PRAGMA user_version=1"); err != nil {
		t.Fatal(err)
	}
	wal, err := os.ReadFile(path + "-wal")
	if err != nil {
		t.Fatal(err)
	}
	_, err = db.Exec("PRAGMA user_version=2")
	if err := errors.Join(err, db.Close()); err != nil {
		t.Fatal(err)
	}
	original, err = os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	alias = filepath.Join(t.TempDir(), filepath.Base(path))
	if err := os.Link(path, alias); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(alias+"-wal", wal, 0600); err != nil {
		t.Fatal(err)
	}
	// Positive control on a disposable copy: the same WAL really
	// does supersede the main file on a normal writable open.
	control := filepath.Join(t.TempDir(), "control.db")
	if err := os.WriteFile(control, original, 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(control+"-wal", wal, 0600); err != nil {
		t.Fatal(err)
	}
	check, err := sql.Open("sqlite", control)
	if err != nil {
		t.Fatal(err)
	}
	var version int
	err = check.QueryRow("PRAGMA user_version").Scan(&version)
	if err := errors.Join(err, check.Close()); err != nil || version != 1 {
		t.Fatalf("invalid stale WAL fixture: version=%d err=%v", version, err)
	}
	checkpointed, err := os.ReadFile(control)
	if err != nil || bytes.Equal(original, checkpointed) {
		t.Fatalf("writable control failed to checkpoint the WAL: %v", err)
	}
	return alias, original
}

func TestStartupRejectsStaleAliasWAL(t *testing.T) {
	id := testReplicaID(2)
	path := filepath.Join(t.TempDir(), "raft.db")
	if err := bootstrapLog(logPaths(path), id, pb.ConfState{Voters: []uint64{1, 2, 3}}); err != nil {
		t.Fatal(err)
	}
	source, err := store.Open(filepath.Join(t.TempDir(), "source.db"), contract.NewFakeClock(time.Unix(100, 0)))
	if err != nil {
		t.Fatal(err)
	}
	defer source.Close()
	j, err := source.StartJournal()
	if err != nil {
		t.Fatal(err)
	}
	seed := logPaths(filepath.Join(t.TempDir(), "log.db"))
	if _, err := j.BackupSeed(t.Context(), seed); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct{ role, path string }{{"log", path}, {"seed", seed.Queue}} {
		t.Run(tc.role, func(t *testing.T) {
			alias, original := staleWALAlias(t, tc.path)
			var err error
			if tc.role == "seed" {
				var opened *store.DB
				opened, err = store.OpenSeed(alias)
				if opened != nil {
					opened.Close()
				}
			} else {
				var log *logStore
				log, err = openLog(alias, id)
				if log != nil {
					log.db.Close()
				}
			}
			after, readErr := os.ReadFile(tc.path)
			if readErr != nil || !bytes.Equal(original, after) {
				t.Fatalf("stale %s WAL changed original on refusal: %v", tc.role, readErr)
			}
			var hold *memberfs.BootstrapHold
			if !errors.Is(err, memberfs.ErrMemberCopy) || !errors.As(err, &hold) || hold.Hold.Code != contract.ReasonCustodyUnconfirmed {
				t.Fatalf("missing %s alias hold: %v", tc.role, err)
			}
		})
	}
}

func TestCommandLogUsesProbedRoot(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("Windows denies moving opened directories")
	}
	id := testReplicaID(2)
	dir := filepath.Join(t.TempDir(), "voter")
	if err := os.Mkdir(dir, 0700); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "raft.db")
	if err := bootstrapLog(logPaths(path), id, pb.ConfState{Voters: []uint64{1, 2, 3}}); err != nil {
		t.Fatal(err)
	}
	root, err := memberfs.OpenLog(path)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	if err := os.Rename(dir, dir+".original"); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(dir, 0700); err != nil {
		t.Fatal(err)
	}
	log, err := openCommandLog(root, filepath.Base(path), id)
	if err != nil {
		t.Fatal(err)
	}
	defer log.db.Close()
	if files, err := os.ReadDir(dir); err != nil || len(files) != 0 {
		t.Fatalf("restart touched the replacement directory: %v %v", files, err)
	}
}

func TestCommandLogRejectsForeignBootstrap(t *testing.T) {
	id := testReplicaID(2)
	path := filepath.Join(t.TempDir(), "raft.db")
	if err := bootstrapLog(logPaths(path), id, pb.ConfState{Voters: []uint64{1, 2, 3}}); err != nil {
		t.Fatal(err)
	}
	for _, field := range []string{"manifest", "generation"} {
		t.Run(field, func(t *testing.T) {
			foreign := id
			if field == "manifest" {
				foreign.Manifest[0] ^= 1
			} else {
				foreign.Generation = "foreign"
			}
			if log, err := openLog(path, foreign); !errors.Is(err, ErrInvalidBootstrap) {
				if log != nil {
					log.db.Close()
				}
				t.Fatalf("accepted foreign %s: %v", field, err)
			}
		})
	}
	log, err := openLog(path, id)
	if err != nil {
		t.Fatal(err)
	}
	log.db.Close()
}

func TestPersistReplacesSuffixAtomically(t *testing.T) {
	path := filepath.Join(t.TempDir(), "raft.db")
	id := testReplicaID(1)
	conf := pb.ConfState{Voters: []uint64{1, 2, 3}}
	if err := bootstrapLog(logPaths(path), id, conf); err != nil {
		t.Fatal(err)
	}
	if bootstrapLog(logPaths(path), id, conf) == nil {
		t.Fatal("bootstrapped over existing state")
	}
	if _, err := openLog(path, testReplicaID(2)); err == nil {
		t.Fatal("reused another member's vote")
	}
	log, err := openLog(path, id)
	if err != nil {
		t.Fatal(err)
	}
	defer log.db.Close()
	first := raft.Ready{
		HardState: pb.HardState{Term: 2, Vote: 1, Commit: 2},
		Entries:   []pb.Entry{{Index: 2, Term: 2}, {Index: 3, Term: 2}, {Index: 4, Term: 2}},
	}
	if err := log.persist(first); err != nil {
		t.Fatal(err)
	}
	if _, err := log.db.Exec("CREATE TEMP TRIGGER fault BEFORE UPDATE ON member BEGIN SELECT RAISE(ABORT,'disk'); END"); err != nil {
		t.Fatal(err)
	}
	replacement := raft.Ready{
		HardState: pb.HardState{Term: 3, Vote: 2, Commit: 3},
		Entries:   []pb.Entry{{Index: 3, Term: 3}},
	}
	if log.persist(replacement) == nil {
		t.Fatal("failed hard state write reported success")
	}
	if err := log.db.Close(); err != nil {
		t.Fatal(err)
	}
	log, err = openLog(path, id)
	if err != nil {
		t.Fatal(err)
	}
	defer log.db.Close()
	if term, err := log.Term(3); err != nil || term != 2 || log.last != 4 || log.hard != first.HardState {
		t.Fatalf("torn suffix %d %v %v", term, log.hard, err)
	}
	if err := log.persist(replacement); err != nil {
		t.Fatal(err)
	}
	if log.last != 3 || log.hard != replacement.HardState || log.persist(replacement) == nil {
		t.Fatal("failed to replace just the uncommitted suffix")
	}
}

func TestBootstrapAttemptOwnership(t *testing.T) {
	id := testReplicaID(1)
	conf := pb.ConfState{Voters: []uint64{1, 2, 3}}
	for _, kind := range []string{"foreign pair", "lone pending", "lone witness", "different attempt", "extra pending", "copied directory"} {
		t.Run(kind, func(t *testing.T) {
			dir := t.TempDir()
			path := filepath.Join(dir, "raft.db")
			witness := path + ".witness"
			pending := path + ".pending-foreign"
			reason := "does not match the opened lock"
			switch kind {
			case "lone witness":
				reason = "lacks a matching"
				if err := os.WriteFile(witness, nil, 0600); err != nil {
					t.Fatal(err)
				}
			case "foreign pair", "lone pending":
				if err := os.WriteFile(pending, []byte("foreign"), 0600); err != nil {
					t.Fatal(err)
				}
				if kind == "foreign pair" {
					if err := os.Link(pending, witness); err != nil {
						t.Fatal(err)
					}
				}
			default:
				interrupt := errors.New("stop before publication")
				if err := bootstrap(logPaths(path), id, conf, func(*os.File) error { return interrupt }); !errors.Is(err, interrupt) {
					t.Fatal(err)
				}
				original, err := filepath.Glob(path + ".pending-*")
				if err != nil || len(original) != 1 {
					t.Fatalf("expected one pending attempt: %v %v", original, err)
				}
				pending = original[0] + "-other"
				switch kind {
				case "different attempt":
					reason = "mismatched attempt attribute"
					if err := os.Rename(original[0], pending); err != nil {
						t.Fatal(err)
					}
				case "extra pending":
					reason = "Multiple pending files"
					if err := os.Link(original[0], pending); err != nil {
						t.Fatal(err)
					}
				case "copied directory":
					// Preserve the exact metadata and hard-link topology,
					// but give the copy a new lock inode.
					data, err := os.ReadFile(witness)
					if err != nil {
						t.Fatal(err)
					}
					dir = t.TempDir()
					path = filepath.Join(dir, "raft.db")
					pending = filepath.Join(dir, filepath.Base(original[0]))
					witness = path + ".witness"
					if err := os.WriteFile(path+".bootstrap.lock", nil, 0600); err != nil {
						t.Fatal(err)
					}
					if err := os.Link(path+".bootstrap.lock", pending); err != nil {
						t.Fatal(err)
					}
					file, err := os.OpenFile(witness, os.O_CREATE|os.O_EXCL|os.O_RDWR, 0600)
					if err != nil {
						t.Fatal(err)
					}
					_, err = file.Write(data)
					if err := errors.Join(err, memberfs.MarkAttempt(file, filepath.Base(pending)), file.Close()); err != nil {
						t.Fatal(err)
					}
				}
			}
			files, err := os.ReadDir(dir)
			if err != nil {
				t.Fatal(err)
			}
			for range 2 {
				err := bootstrapLog(logPaths(path), id, conf)
				var hold *memberfs.BootstrapHold
				if !errors.Is(err, ErrInvalidBootstrap) || !errors.As(err, &hold) {
					t.Fatalf("accepted %s: %v", kind, err)
				}
				if !strings.Contains(hold.Hold.Detail, reason) || !strings.Contains(err.Error(), filepath.Base(witness)) ||
					(kind != "lone witness" && !strings.Contains(err.Error(), filepath.Base(pending))) ||
					!strings.Contains(hold.Hold.Next, "quarantine directory, then retry") || !strings.Contains(hold.Hold.Next, "Never delete") {
					t.Fatalf("unactionable %s: %v", kind, err)
				}
				if hold.Hold.Owner != contract.OwnerOperator || hold.Hold.Code != contract.ReasonCustodyUnconfirmed {
					t.Fatalf("bootstrap lost %s hold: %v", kind, err)
				}
			}
			for _, file := range files {
				if _, err := os.Stat(filepath.Join(dir, file.Name())); err != nil {
					t.Fatalf("reclaimed %s: %v", kind, err)
				}
			}
			if names, err := filepath.Glob(path + ".pending-*"); err != nil || len(names) > 2 {
				t.Fatalf("accumulated abandoned logs: %v %v", names, err)
			}
		})
	}
}

func TestBootstrapBounds(t *testing.T) {
	id := testReplicaID(1)
	id.Cluster = strings.Repeat("c", store.MaxIdentityBytes)
	id.Generation = strings.Repeat("g", store.MaxIdentityBytes)
	conf := pb.ConfState{Voters: []uint64{1, 2, 3}}
	for member := 4; member <= maxMembers; member++ {
		conf.Learners = append(conf.Learners, uint64(member))
	}
	for _, field := range []string{"cluster", "generation", "members"} {
		bad, group := id, conf
		switch field {
		case "cluster":
			bad.Cluster += "c"
		case "generation":
			bad.Generation += "g"
		case "members":
			group.Learners = append(group.Learners, maxMembers+1)
		}
		dir := t.TempDir()
		if err := bootstrapLog(logPaths(filepath.Join(dir, "raft.db")), bad, group); !errors.Is(err, ErrInvalidBootstrap) {
			t.Fatalf("unbounded %s: %v", field, err)
		}
		if files, err := os.ReadDir(dir); err != nil || len(files) != 0 {
			t.Fatalf("created staging for oversized %s: %v %v", field, files, err)
		}
	}
	for _, field := range []string{"config", "hard"} {
		path := filepath.Join(t.TempDir(), "raft.db")
		if err := bootstrapLog(logPaths(path), id, conf); err != nil {
			t.Fatal(err)
		}
		log, err := openLog(path, id)
		if err != nil {
			t.Fatal(err)
		}
		// Append well-formed unknown protobuf fields so unmarshal alone
		// would accept this unbounded durable record.
		padding := strings.Repeat("\x78\x01", maxConfigBytes)
		_, err = log.db.Exec("UPDATE member SET "+field+"=cast("+field+"||? AS BLOB)", []byte(padding))
		if err := errors.Join(err, log.db.Close()); err != nil {
			t.Fatal(err)
		}
		if reopened, err := openLog(path, id); !errors.Is(err, ErrInvalidBootstrap) {
			if reopened != nil {
				reopened.db.Close()
			}
			t.Fatalf("read oversized %s: %v", field, err)
		}
	}
}

func TestBootstrapBeforeAttribute(t *testing.T) {
	id := testReplicaID(1)
	conf := pb.ConfState{Voters: []uint64{1, 2, 3}}
	const crash = 42
	if path := os.Getenv("MYCE_BEFORE_ATTRIBUTE"); path != "" {
		err := bootstrapWith(logPaths(path), id, conf, (*os.File).Sync, func(file *os.File, token string) error {
			if strings.HasSuffix(file.Name(), ".new") {
				os.Exit(crash)
			}
			return memberfs.MarkAttempt(file, token)
		})
		t.Fatalf("missed attribute boundary: %v", err)
	}
	dir := t.TempDir()
	path := filepath.Join(dir, "raft.db")
	child := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestBootstrapBeforeAttribute$")
	child.Env = append(os.Environ(), "MYCE_BEFORE_ATTRIBUTE="+path)
	testhost.InheritSlot(child)
	output, err := child.CombinedOutput()
	var exit *exec.ExitError
	if !errors.As(err, &exit) || exit.ExitCode() != crash {
		t.Fatalf("missed creation before attribute: %v %s", err, output)
	}
	staged, err := filepath.Glob(path + ".pending-*.new")
	if err != nil || len(staged) != 1 {
		t.Fatalf("expected exclusive creation: %v %v", staged, err)
	}
	original, err := os.Stat(staged[0])
	if err != nil {
		t.Fatal(err)
	}
	if err := bootstrapLog(logPaths(path), id, conf); err != nil {
		t.Fatalf("stranded pre-attribute creation: %v", err)
	}
	preserved, err := filepath.Glob(filepath.Join(dir, ".bootstrap-quarantine-*", filepath.Base(staged[0])))
	if err != nil || len(preserved) != 1 {
		t.Fatalf("missing quarantined creation: %v %v", preserved, err)
	}
	info, err := os.Stat(preserved[0])
	if err != nil || !os.SameFile(info, original) {
		t.Fatalf("lost interrupted creation: %v", err)
	}
	if entries, err := filepath.Glob(path + ".pending-*"); err != nil || len(entries) != 0 {
		t.Fatalf("left a pending claim: %v %v", entries, err)
	}
}

func TestBootstrapRequiresQueueRoot(t *testing.T) {
	dir := t.TempDir()
	queue := filepath.Join(t.TempDir(), "unavailable")
	paths := memberfs.Paths{Log: filepath.Join(dir, "raft.db"), Queue: filepath.Join(queue, "queue.db")}
	err := bootstrapLog(paths, testReplicaID(1), pb.ConfState{Voters: []uint64{1, 2, 3}})
	var hold *memberfs.BootstrapHold
	if !errors.As(err, &hold) || !errors.Is(err, os.ErrNotExist) || !strings.Contains(hold.Hold.Detail, fmt.Sprintf("%q", queue)) {
		t.Fatalf("ignored unavailable queue root: %v", err)
	}
	if files, err := os.ReadDir(dir); err != nil || len(files) != 0 {
		t.Fatalf("started log staging before queue probe: %v %v", files, err)
	}
}

func TestBootstrapForeignCreation(t *testing.T) {
	paths := logPaths(filepath.Join(t.TempDir(), "raft.db"))
	id := testReplicaID(1)
	conf := pb.ConfState{Voters: []uint64{1, 2, 3}}
	stop := errors.New("interrupt before witness")
	err := bootstrapWith(paths, id, conf, (*os.File).Sync, func(f *os.File, token string) error {
		if err := memberfs.MarkAttempt(f, "other"); err != nil {
			return err
		}
		return stop
	})
	if !errors.Is(err, stop) {
		t.Fatal(err)
	}
	staged, err := filepath.Glob(paths.Log + ".pending-*.new")
	if err != nil || len(staged) != 1 {
		t.Fatalf("missing temporary file: %v %v", staged, err)
	}
	if err := bootstrapLog(paths, id, conf); !errors.Is(err, memberfs.ErrAttempt) {
		t.Fatalf("ignored foreign temporary attribute: %v", err)
	}
	if _, err := os.Stat(staged[0]); err != nil {
		t.Fatalf("moved foreign temporary file: %v", err)
	}
}
