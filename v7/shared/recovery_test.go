package shared

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync/atomic"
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

var barrierID atomic.Uint64

func TestBlockedVoter(t *testing.T) {
	for _, id := range []uint64{1, 2, 3} {
		t.Run(fmt.Sprint(id), func(t *testing.T) {
			// Stop inside the actual SQLite insert. The Raft owner cannot
			// process even a tick while this write is outstanding.
			entered, release := make(chan struct{}), make(chan struct{})
			name := fmt.Sprintf("stall_%d", barrierID.Add(1))
			sqlite.MustRegisterScalarFunction(name, 0, func(*sqlite.FunctionContext, []driver.Value) (driver.Value, error) {
				close(entered)
				<-release
				return nil, nil
			})
			m := cluster(t)
			leader := m.campaign()
			slow := m.peers[id].node
			if _, err := slow.log.db.Exec("CREATE TEMP TRIGGER stall BEFORE INSERT ON entries BEGIN SELECT " + name + "(); END"); err != nil {
				t.Fatal(err)
			}
			done := make(chan error, 1)
			if id == 1 {
				term := leader.LeaderTerm()
				go func() { done <- leader.Propose(term, []byte("blocked")) }()
			} else {
				m.propose(leader, "healthy")
				for i, msg := range m.queue {
					if msg.to == id && msg.kind == pb.MsgApp {
						m.queue = slices.Delete(m.queue, i, i+1)
						go func() { done <- slow.Step(1, msg.data) }()
						break
					}
				}
			}
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			defer func() {
				close(release)
				select {
				case err := <-done:
					if !errors.Is(err, ErrWithdrawn) {
						t.Errorf("blocked owner resumed: %v", err)
					}
				case <-ctx.Done():
					t.Error("owner did not exit")
				}
			}()
			select {
			case <-entered:
			case <-ctx.Done():
				t.Fatal("owner never reached disk barrier")
			}
			m.clock.Advance(3 * time.Second)
			select {
			case <-slow.cfg.Transport.(*link).closed:
			case <-ctx.Done():
				t.Fatal("watchdog waited for disk")
			}
			if id == 1 {
				m.propose(m.successor(), "healthy")
			}
			m.drain()
			for _, r := range m.peers[1:] {
				if r.node != slow && !slices.Equal(r.values, []string{"healthy"}) {
					t.Fatalf("peer %d applied %v before unblocking", r.id.Member, r.values)
				}
			}
		})
	}
}

func queueCluster(t *testing.T) *network {
	t.Helper()
	return seedCluster(t, t.TempDir(), testReplicaID(1))
}

func seedCluster(t *testing.T, root string, bootstrap store.ReplicaID) *network {
	t.Helper()
	source, err := store.Open(filepath.Join(t.TempDir(), "source.db"), contract.NewFakeClock(time.Unix(900, 0)))
	if err != nil {
		t.Fatal(err)
	}
	defer source.Close()
	if _, err := source.Write(func(tx *store.Tx) error { return tx.Put(store.Settings, "first", true) }); err != nil {
		t.Fatal(err)
	}
	return newNetwork(t, root, source, bootstrap)
}

func queueJob(tx *store.Tx) ([]byte, error) {
	if err := tx.PutJob(&store.Job{ID: "job", State: contract.StateQueued}); err != nil {
		return nil, err
	}
	return []byte("job"), tx.Ledger("job", contract.LedgerEntry{Kind: "state"})
}

func TestRestartReplaysOnlyCommittedSuffix(t *testing.T) {
	for _, point := range []string{"before apply", "after apply"} {
		t.Run(point, func(t *testing.T) {
			m := queueCluster(t)
			leader := m.campaign()
			op := store.Operation{ID: "second", Digest: sha256.Sum256([]byte("submit"))}
			req, err := leader.admit(t.Context(), leader.LeaderTerm(), &op, queueJob, func(seq uint64) {
				t.Errorf("published sequence %d across interrupted apply", seq)
			})
			if err != nil {
				t.Fatal(err)
			}
			interrupted := errors.New("crash after durable Raft commit")
			apply := leader.cfg.Apply
			leader.cfg.Apply = func(e pb.Entry) error {
				if point == "after apply" {
					if err := apply(e); err != nil {
						return err
					}
				}
				return interrupted
			}
			m.untilProposed(req)
			if leader.queue.Seq() != 1 || leader.log.last == leader.log.hard.Commit {
				t.Fatal("proposal admission advanced queue state")
			}
			for len(m.queue) > 0 && err == nil {
				p := m.queue[0]
				m.queue = m.queue[1:]
				err = m.deliver(p)
			}
			if !errors.Is(err, interrupted) || leader.log.hard.Commit != leader.applied+1 || leader.LeaderTerm() != 0 {
				t.Fatalf("missed committed suffix: %v", err)
			}
			if _, err := req.Wait(); !errors.Is(err, ErrWithdrawn) {
				t.Fatalf("reply escaped interrupted apply: %v", err)
			}
			m.queue = nil
			for range 2 {
				m.stop(1)
				m.start(1)
				checkQueueCopy(t, m.peers[1].node, op)
			}
			m.stop(1)
			next := m.successor()
			retry, err := next.Write(t.Context(), next.LeaderTerm(), op, neverExecute)
			if err != nil {
				t.Fatal(err)
			}
			m.drain()
			if result, err := retry.Wait(); err != nil || !result.Replayed || result.Seq != 2 || string(result.Value) != "job" {
				t.Fatalf("lost reply recovered as %+v: %v", result, err)
			}
			m.start(1)
			m.advance(4)
			for _, r := range m.peers[1:] {
				checkQueueCopy(t, r.node, op)
			}
		})
	}
}

func checkQueueCopy(t *testing.T, n *Node, op store.Operation) {
	t.Helper()
	if n.applied != n.log.hard.Commit || n.queue.Seq() != 2 {
		t.Fatalf("member %d: applied %d, committed %d, seq %d", n.cfg.Member, n.applied, n.log.hard.Commit, n.queue.Seq())
	}
	err := n.queue.Read(func(tx *store.Tx) error {
		var first bool
		if _, err := tx.Get(store.Settings, "first", &first); err != nil || !first {
			return fmt.Errorf("lost seed fact: %v", err)
		}
		if job, err := tx.Job("job"); err != nil || job == nil || job.State != contract.StateQueued {
			return fmt.Errorf("recovered job %+v: %v", job, err)
		}
		var receipt store.Receipt
		if _, err := tx.Get("receipts", op.ID, &receipt); err != nil || receipt.Operation != op || receipt.Seq != 2 || string(receipt.Outcome) != "job" {
			return fmt.Errorf("recovered receipt %+v: %v", receipt, err)
		}
		if rows, err := tx.Count(store.Ledger, ""); err != nil || rows != 1 {
			return fmt.Errorf("recovered %d ledger rows: %v", rows, err)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	events, err := n.queue.Changes(1, 10)
	if err != nil || len(events) != 1 || events[0].Seq != 2 || len(events[0].Changes) != 2 {
		t.Fatalf("recovered events %+v: %v", events, err)
	}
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
	return openLogAt(root, filepath.Base(path), id)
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
	id.SealedSeq = 1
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
	m := seedCluster(t, root, id)
	peer := m.peers[2]
	fresh, err := os.Stat(peer.path)
	if err != nil || os.SameFile(original, fresh) {
		t.Fatalf("retry reused interrupted log: %v", err)
	}
	m.stop(2)
	cfg := Config{ReplicaID: peer.id, Clock: m.clock, Transport: &link{2, m, make(chan struct{})},
		LocalTimeout: time.Second, CommitTimeout: time.Second}
	if n, err := OpenQueue(torn, peer.queuePath, cfg); !errors.Is(err, ErrInvalidBootstrap) {
		if n != nil {
			n.Close()
		}
		t.Fatalf("torn log did not fail bootstrap validation: %v", err)
	}
	if err := bootstrapLog(logPaths(path), id, conf); !errors.Is(err, os.ErrExist) {
		t.Fatalf("replaced a published generation: %v", err)
	}
	leader := m.campaign()
	op := store.Operation{ID: "second", Digest: sha256.Sum256([]byte("submit"))}
	req, err := leader.Write(t.Context(), leader.LeaderTerm(), op, queueJob)
	if err != nil {
		t.Fatal(err)
	}
	m.drain()
	if _, err := req.Wait(); err != nil {
		t.Fatal(err)
	}
	m.start(2)
	m.advance(4)
	if peer.node.rejoining || peer.node.boot != 2 {
		t.Fatalf("complete generation failed rejoin: boot %d, probing %v", peer.node.boot, peer.node.rejoining)
	}
	checkQueueCopy(t, peer.node, op)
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

func TestQueueRejectsCopiedMember(t *testing.T) {
	m := queueCluster(t)
	m.campaign()
	r := m.peers[2]
	boot := r.node.boot
	m.stop(2)
	dir := filepath.Dir(r.path)
	original := dir + ".original"
	if err := os.Rename(dir, original); err != nil {
		t.Fatal(err)
	}
	// Replace the entire member at its old path, including sidecars and
	// bootstrap lock. Supply the exact configuration of the stopped voter.
	if err := os.CopyFS(dir, os.DirFS(original)); err != nil {
		t.Fatal(err)
	}
	queue := filepath.Join(original, filepath.Base(r.queuePath))
	log := filepath.Join(original, filepath.Base(r.path))
	reject := func(logPath, queuePath, role string) {
		t.Helper()
		cfg := Config{ReplicaID: r.id, Clock: m.clock, Transport: &link{2, m, make(chan struct{})},
			LocalTimeout: time.Second, CommitTimeout: time.Second}
		node, err := OpenQueue(logPath, queuePath, cfg)
		if node != nil {
			node.Close()
		}
		var hold *memberfs.BootstrapHold
		if !errors.Is(err, memberfs.ErrMemberCopy) || !errors.As(err, &hold) ||
			hold.Hold.Code != contract.ReasonCustodyUnconfirmed || !strings.Contains(hold.Hold.Detail, role+" database") ||
			!strings.Contains(hold.Hold.Next, "Quarantine") {
			t.Fatalf("missing copied %s hold: %v", role, err)
		}
	}
	reject(r.path, r.queuePath, "queue")
	reject(r.path, queue, "log")
	reject(log, r.queuePath, "queue")
	// A hard link keeps the inode but changes its WAL directory or basename.
	other := filepath.Join(t.TempDir(), filepath.Base(log))
	if err := os.Link(log, other); err != nil {
		t.Fatal(err)
	}
	reject(other, queue, "log")
	if err := os.Link(queue, queue+".alias"); err != nil {
		t.Fatal(err)
	}
	reject(log, queue+".alias", "queue")
	// A file-only restore retains both the parent and the filename.
	if err := os.Rename(log, log+".original"); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(r.path)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(log, data, 0600); err != nil {
		t.Fatal(err)
	}
	reject(log, queue, "log")
	if err := os.Rename(log, log+".copy"); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(log+".original", log); err != nil {
		t.Fatal(err)
	}
	r.path, r.queuePath = log, queue
	m.start(2)
	if r.node.boot != boot+1 {
		t.Fatal("refusal changed the original member's boot counter")
	}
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

func TestQueueRejectsStaleAliasWAL(t *testing.T) {
	m := queueCluster(t)
	m.campaign()
	m.stop(2)
	r := m.peers[2]
	source, err := store.Open(filepath.Join(t.TempDir(), "source.db"), m.clock)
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
	for _, tc := range []struct{ role, path string }{
		{"queue", r.queuePath}, {"log", r.path}, {"seed", seed.Queue},
	} {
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
				log, queue := r.path, r.queuePath
				if tc.role == "log" {
					log = alias
				} else {
					queue = alias
				}
				cfg := Config{ReplicaID: r.id, Clock: m.clock, Transport: &link{2, m, make(chan struct{})},
					LocalTimeout: time.Second, CommitTimeout: time.Second}
				var node *Node
				node, err = OpenQueue(log, queue, cfg)
				if node != nil {
					node.Close()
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
	m.start(2)
}

func TestReplicaRestartUsesProbedRoots(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("Windows denies moving opened directories")
	}
	m := queueCluster(t)
	m.stop(2)
	r := m.peers[2]
	roots, err := (memberfs.Paths{Log: r.path, Queue: r.queuePath}).Open()
	if err != nil {
		t.Fatal(err)
	}
	defer roots.Close()
	dir := filepath.Dir(r.path)
	if err := os.Rename(dir, dir+".original"); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(dir, 0700); err != nil {
		t.Fatal(err)
	}
	queue, _, err := store.OpenReplicaAt(roots.Queue, filepath.Base(r.queuePath), r.id, m.clock)
	if err != nil {
		t.Fatal(err)
	}
	defer queue.Close()
	log, err := openLogAt(roots.Log, filepath.Base(r.path), r.id)
	if err != nil {
		t.Fatal(err)
	}
	defer log.db.Close()
	if files, err := os.ReadDir(dir); err != nil || len(files) != 0 {
		t.Fatalf("restart touched the replacement directory: %v %v", files, err)
	}
}

func TestQueueRejectsForeignBootstrap(t *testing.T) {
	original := queueCluster(t)
	original.campaign()
	local := original.peers[2]
	position := local.node.applied
	term := local.node.appliedTerm
	original.stop(2)
	for _, field := range []string{"generation", "manifest"} {
		t.Run(field, func(t *testing.T) {
			id := testReplicaID(1)
			if field == "manifest" {
				id.Manifest[0] ^= 1
			}
			other := seedCluster(t, t.TempDir(), id)
			other.campaign()
			foreign := other.peers[2]
			if foreign.node.applied != position || foreign.node.appliedTerm != term || position <= Genesis {
				t.Fatal("bootstrap swap requires matching applied positions after election")
			}
			if foreign.id.Generation == local.id.Generation || (foreign.id.Manifest == local.id.Manifest) != (field == "generation") {
				t.Fatalf("did not independently provision a foreign %s", field)
			}
			boot := foreign.node.boot
			other.stop(2)
			// Match the configured identity to each file in turn. Both
			// persistent bindings must independently reject the swap.
			// Forge only the generation in the disposable log for the
			// manifest case. That leaves exactly one mismatched field.
			setGeneration := func(generation string) {
				t.Helper()
				root, err := os.OpenRoot(filepath.Dir(foreign.path))
				if err != nil {
					t.Fatal(err)
				}
				defer root.Close()
				db, _, err := store.OpenRaftLog(root, filepath.Base(foreign.path))
				if err != nil {
					t.Fatal(err)
				}
				_, err = db.Exec("UPDATE member SET generation=?", generation)
				if err := errors.Join(err, db.Close()); err != nil {
					t.Fatal(err)
				}
			}
			logID := foreign.id
			if field == "manifest" {
				logID.Generation = local.id.Generation
				setGeneration(logID.Generation)
			}
			for _, expected := range []store.ReplicaID{local.id, logID} {
				cfg := Config{ReplicaID: expected, Clock: other.clock, Transport: &link{2, other, make(chan struct{})},
					LocalTimeout: time.Second, CommitTimeout: time.Second}
				if n, err := OpenQueue(foreign.path, local.queuePath, cfg); err == nil {
					n.Close()
					t.Fatalf("accepted foreign %s", field)
				}
			}
			if field == "manifest" {
				setGeneration(foreign.id.Generation)
			}
			other.start(2)
			if foreign.node.boot != boot+1 || foreign.node.applied != position {
				t.Fatal("rejected swap started a boot or prevented a matching reseed")
			}
		})
	}
	original.start(2)
	if local.node.applied != position || local.node.appliedTerm != term {
		t.Fatal("original member failed to restart at its committed position")
	}
}

func TestQueueRejectsMismatchedLog(t *testing.T) {
	m := queueCluster(t)
	m.campaign()
	for _, id := range []uint64{2, 3} {
		r := m.peers[id]
		n := r.node
		m.stop(id)
		// Pair the queue with a different log at the same identity.
		// One is too short, the other has a different committed term.
		path := filepath.Join(t.TempDir(), "other.db")
		if err := bootstrapLog(memberfs.Paths{Log: path, Queue: r.queuePath}, r.id, n.log.conf); err != nil {
			t.Fatal(err)
		}
		if id == 3 {
			log, err := openLog(path, r.id)
			if err != nil {
				t.Fatal(err)
			}
			if err := log.persist(raft.Ready{
				HardState: pb.HardState{Term: 3, Commit: 2},
				Entries:   []pb.Entry{{Index: 2, Term: 3}},
			}); err != nil {
				t.Fatal(err)
			}
			if err := log.db.Close(); err != nil {
				t.Fatal(err)
			}
		}
		cfg := Config{ReplicaID: r.id, Clock: m.clock, Transport: &link{id, m, make(chan struct{})},
			LocalTimeout: time.Second, CommitTimeout: time.Second}
		if other, err := OpenQueue(path, r.queuePath, cfg); err == nil {
			other.Close()
			t.Fatalf("member %d accepted a mismatched log", id)
		}
		m.start(id)
	}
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
				_, err = OpenQueue(path, filepath.Join(dir, "queue.db"), Config{})
				if !errors.As(err, &hold) || hold.Hold.Owner != contract.OwnerOperator || hold.Hold.Code != contract.ReasonCustodyUnconfirmed {
					t.Fatalf("startup lost %s hold: %v", kind, err)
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
