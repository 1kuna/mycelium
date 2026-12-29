package standby

import (
	"bufio"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hashicorp/go-msgpack/v2/codec"
	"github.com/hashicorp/raft"

	"mycelium/v7/contract"
	"mycelium/v7/localfs"
	"mycelium/v7/store"
)

// The proxy gates only snapshots. Writes, votes, and heartbeats continue.
func TestSnapshotCatchup(t *testing.T) {
	full := os.Getenv("MYCE_FULL_CATCHUP_TEST") == "1"
	trailing, size := 16, int64(8<<20)
	if full {
		trailing, size = defaultTrailing, 713216*4096
	}
	lead := catchupLeader(t, trailing, size, full)
	peer := startCatchupMember(t, lead, "peer")
	must(t, lead.Raft.AddVoter(peer.ID(), raft.ServerAddress(peer.cfg.Listen), 0, 0).Error())
	waitCaughtUp(t, lead, peer)

	var ids []string
	submit := func(count int) { ids = submitCatchupJobs(t, lead, ids, count) }
	var recovering Config
	if full {
		old := startCatchupMember(t, lead, "lost-wal")
		must(t, lead.Raft.AddVoter(old.ID(), raft.ServerAddress(old.cfg.Listen), 0, 0).Error())
		waitCaughtUp(t, lead, old)
		_, err := old.logs.db.Exec("PRAGMA wal_checkpoint(TRUNCATE)")
		must(t, err)
		submit(1)
		waitCaughtUp(t, lead, old)
		recovering = loseCatchupWAL(t, old)
		must(t, lead.Raft.RemoveServer("lost-wal", 0, 0).Error())
		must(t, Forget(recovering.Queue, lead.Raft.CurrentTerm()))
		t.Log("removed the old member's WAL, verified that it refused to start, and re-enrolled it under a new ID")
	}
	submit(trailing + 32)
	must(t, lead.Raft.Snapshot().Error())
	if recovering.Queue == nil {
		recovering = Config{Listen: address(t), Queue: take(t, t.TempDir()), Joins: true, Trailing: uint64(trailing)}
	}
	recovering.ID = "next"
	next := startCatchup(t, recovering)
	next.Admit(lead.Raft.CurrentTerm())
	at, transfers, copies := catchupProxy(t, next.cfg.Listen)
	must(t, lead.Raft.AddNonvoter(next.ID(), raft.ServerAddress(at), 0, 0).Error())

	resume := gatedSnapshot(t, transfers)
	first, err := lead.logs.FirstIndex()
	must(t, err)
	checkRetention := func(change string) {
		t.Helper()
		submit(trailing + 32)
		err := lead.Raft.Snapshot().Error()
		if err == nil || !strings.HasSuffix(err.Error(), raft.ErrNothingNewToSnapshot.Error()) {
			t.Fatalf("%s: compaction while a snapshot was in flight: %v", change, err)
		}
		trimmed, err := lead.logs.FirstIndex()
		must(t, err)
		if trimmed != first {
			t.Fatalf("%s: first log entry moved from %d to %d", change, first, trimmed)
		}
		t.Logf("%s: held the full copy across %d accepted jobs", change, trailing+32)
	}
	checkRetention("snapshot in flight")
	if !full {
		const unrelated = "unrelated"
		original, replacement := address(t), address(t)
		for replacement == original {
			replacement = address(t)
		}
		must(t, lead.Raft.AddNonvoter(unrelated, raft.ServerAddress(original), 0, 0).Error())
		checkRetention("unrelated member added")
		must(t, lead.Raft.AddNonvoter(unrelated, raft.ServerAddress(replacement), 0, 0).Error())
		checkRetention("unrelated member address changed")
		must(t, lead.Raft.RemoveServer(unrelated, 0, 0).Error())
		checkRetention("unrelated member removed")
	}
	resume <- true
	if !full {
		waitCaughtUp(t, lead, next)
		if copies.Load() != 1 {
			t.Fatalf("receiver caught up after %d full copies", copies.Load())
		}
		return
	}
	nextSubmit := time.Now().Add(250 * time.Millisecond)
	for deadline := time.Now().Add(2 * time.Minute); ; {
		last, applied := lead.Raft.LastIndex(), next.Raft.AppliedIndex()
		if lag := last - applied; lag == 0 {
			if copies.Load() != 1 {
				t.Fatalf("recovering member reached zero lag after %d full copies", copies.Load())
			}
			t.Logf("lag zero at %d with %d full copies", next.Raft.AppliedIndex(), copies.Load())
			break
		} else if time.Now().After(deadline) {
			t.Fatalf("lag %d after %d full copies", lag, copies.Load())
		}
		select {
		case <-transfers:
			t.Fatal("recovering member needed another full copy")
		case <-time.After(20 * time.Millisecond):
		}
		if time.Now().After(nextSubmit) {
			submit(1)
			nextSubmit = time.Now().Add(250 * time.Millisecond)
		}
	}
	// Abort a second stream before installation. Its partial file must go,
	// and the leader must compact the tail with the ordinary trailing window.
	submit(trailing + 32)
	waitCaughtUp(t, lead, next)
	meta, interrupted, err := lead.logs.base.Open("")
	must(t, err)
	defer interrupted.Close()
	request := &raft.InstallSnapshotRequest{
		RPCHeader:       raft.RPCHeader{ProtocolVersion: raft.ProtocolVersionMax, ID: []byte(lead.ID()), Addr: []byte(lead.cfg.Listen)},
		SnapshotVersion: meta.Version, Term: lead.Raft.CurrentTerm(), LastLogIndex: meta.Index, LastLogTerm: meta.Term,
		Configuration: raft.EncodeConfiguration(meta.Configuration), ConfigurationIndex: meta.ConfigurationIndex, Size: meta.Size,
	}
	aborted := make(chan error, 1)
	go func() {
		var reply raft.InstallSnapshotResponse
		err := lead.trans.(transport).InstallSnapshot(next.ID(), raft.ServerAddress(at), request, &reply, interrupted)
		aborted <- errors.Join(err, interrupted.Close())
	}()
	resume = gatedSnapshot(t, transfers)
	submit(32)
	waitForCopies(t, next, 2)
	before, freeBefore := catchupLogSpace(t, lead)
	if before > 512<<20 {
		t.Fatalf("retained log grew to %d bytes", before)
	}
	resume <- false
	select {
	case err := <-aborted:
		if err == nil {
			t.Fatal("aborted stream unexpectedly succeeded")
		}
	case <-time.After(time.Minute):
		t.Fatal("sender did not return after abort")
	}
	if err := lead.Raft.Snapshot().Error(); err != nil && !errors.Is(err, raft.ErrNothingNewToSnapshot) {
		t.Fatal(err)
	}
	after, freeAfter := catchupLogSpace(t, lead)
	if after >= before || freeAfter <= freeBefore {
		t.Fatalf("abort left log space pinned: payload %d -> %d, reusable pages %d -> %d",
			before, after, freeBefore, freeAfter)
	}
	t.Logf("after abort: log payload %d -> %d bytes, reusable pages %d -> %d", before, after, freeBefore, freeAfter)

	waitCaughtUp(t, lead, next)
	waitForCopies(t, next, 1)
	must(t, lead.Raft.AddVoter(next.ID(), raft.ServerAddress(at), 0, 0).Error())
	waitCaughtUp(t, lead, next)
	lead.file.mu.Lock()
	wantSums := slices.Clone(lead.file.sums)
	lead.file.mu.Unlock()
	next.file.mu.Lock()
	match := slices.Equal(next.file.sums, wantSums)
	next.file.mu.Unlock()
	if !match {
		t.Fatal("the recovering member's page checksums differ")
	}
	must(t, next.file.copyTo(io.Discard, nil))
	next.Compared(contract.CopySame)
	peer.Compared(contract.CopySame)
	must(t, lead.db.Close())
	lead.db = nil
	must(t, lead.Move(next.ID()))
	next.lead(t)
	must(t, next.db.Read(func(tx *store.Tx) error {
		for _, id := range ids {
			j, err := tx.Job(id)
			if err != nil {
				return err
			}
			if j == nil || j.Spec.SubmissionKey != id {
				return fmt.Errorf("accepted job %q missing after takeover", id)
			}
		}
		return nil
	}))
	t.Logf("page checksums matched and all %d accepted job IDs survived takeover", len(ids))
	free, total, err := localfs.Usage(next.cfg.Queue.Dir())
	must(t, err)
	t.Logf("lab volume used %d of %d bytes after takeover", total-free, total)
}

func TestRemovedMemberCannotHoldSnapshot(t *testing.T) {
	lead := catchupLeader(t, 16, 8<<20, false)
	ids := submitCatchupJobs(t, lead, nil, 48)
	must(t, lead.Raft.Snapshot().Error())

	member := startCatchupMember(t, lead, "removed")
	at, transfers, _ := catchupProxy(t, member.cfg.Listen)
	must(t, lead.Raft.AddNonvoter(member.ID(), raft.ServerAddress(at), 0, 0).Error())
	first := gatedSnapshot(t, transfers)
	must(t, lead.Raft.RemoveServer(member.ID(), 0, 0).Error())
	first <- false
	retry := gatedSnapshot(t, transfers) // Raft makes one final attempt after removal.

	submitCatchupJobs(t, lead, ids, 48)
	before, err := lead.logs.FirstIndex()
	must(t, err)
	must(t, lead.Raft.Snapshot().Error())
	after, err := lead.logs.FirstIndex()
	must(t, err)
	if after <= before {
		t.Fatalf("removed receiver pinned the log at %d", before)
	}
	t.Logf("trimmed the log from %d to %d during the removed receiver's last copy", before, after)
	retry <- true
}

func gatedSnapshot(t *testing.T, transfers <-chan chan bool) chan bool {
	t.Helper()
	select {
	case resume := <-transfers:
		return resume
	case <-time.After(time.Minute):
		t.Fatal("no full snapshot reached the receiver")
		return nil
	}
}

func catchupLeader(t *testing.T, trailing int, size int64, full bool) *queue {
	t.Helper()
	cfg := Config{ID: "home", Listen: address(t), Queue: take(t, t.TempDir()), Trailing: uint64(trailing)}
	fillCatchupQueue(t, cfg.Queue, size)
	seed(t, cfg)
	lead := startCatchup(t, cfg)
	lead.lead(t)
	if !full {
		b := lead.logs.base
		b.mu.Lock()
		b.room = func() bool { return true }
		b.mu.Unlock()
	}
	return lead
}

func startCatchupMember(t *testing.T, lead *queue, id string) *queue {
	t.Helper()
	member := startCatchup(t, Config{ID: id, Listen: address(t), Queue: take(t, t.TempDir()), Joins: true, Trailing: lead.cfg.Trailing})
	member.Admit(lead.Raft.CurrentTerm())
	return member
}

func startCatchup(t *testing.T, cfg Config) *queue {
	t.Helper()
	n, err := Start(cfg)
	must(t, err)
	q := &queue{Node: n}
	t.Cleanup(func() {
		if q.Node == nil {
			return
		}
		if q.db != nil {
			must(t, q.db.Close())
		}
		must(t, q.Close())
	})
	return q
}

func submitCatchupJobs(t *testing.T, lead *queue, ids []string, count int) []string {
	t.Helper()
	for range count {
		id := fmt.Sprintf("job-%06d", len(ids))
		_, err := lead.db.Write(func(tx *store.Tx) error {
			return tx.PutJob(&store.Job{ID: id, Spec: contract.Spec{Project: "lab", SubmissionKey: id}, State: contract.StateQueued})
		})
		must(t, err)
		ids = append(ids, id)
	}
	must(t, lead.Confirm())
	return ids
}

func loseCatchupWAL(t *testing.T, q *queue) Config {
	t.Helper()
	c := q.cfg
	path := logPath(c.Queue)
	info, err := os.Stat(path + "-wal")
	must(t, err)
	if info.Size() == 0 {
		t.Fatal("the recovering member has no uncheckpointed WAL")
	}
	// Save the main log file before clean shutdown checkpoints the WAL.
	// Restoring that file alone represents losing the WAL at this point.
	log, err := os.ReadFile(path)
	must(t, err)
	must(t, q.Close())
	q.Node = nil
	must(t, os.WriteFile(path, log, 0o600))
	c.Queue = take(t, filepath.Dir(c.Queue.File()))
	restarted, err := Start(c)
	if !errors.Is(err, store.ErrCorrupt) {
		if restarted != nil {
			restarted.Close()
		}
		t.Fatalf("missing WAL did not cause a corrupt log refusal: %v", err)
	}
	return c
}

func waitForCopies(t *testing.T, receiver *queue, want int) {
	t.Helper()
	for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(20 * time.Millisecond) {
		copies, err := receiver.cfg.Queue.Copies()
		must(t, err)
		if len(copies) == want {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("receiver has %d copy files, want %d", len(copies), want)
		}
	}
}

func catchupLogSpace(t *testing.T, q *queue) (payload, reusable int64) {
	t.Helper()
	err := q.logs.db.QueryRow("SELECT coalesce(sum(length(data)), 0), (SELECT freelist_count FROM pragma_freelist_count) FROM log").Scan(&payload, &reusable)
	must(t, err)
	return payload, reusable
}

func waitCaughtUp(t *testing.T, lead, peer *queue) {
	t.Helper()
	for deadline := time.Now().Add(time.Minute); ; time.Sleep(20 * time.Millisecond) {
		if peer.Raft.AppliedIndex() == lead.Raft.LastIndex() && peer.file.at() == lead.file.at() {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s did not reach %s: applied %d of %d, marks %v and %v", peer.ID(), lead.ID(),
				peer.Raft.AppliedIndex(), lead.Raft.LastIndex(), peer.file.at(), lead.file.at())
		}
	}
}

func fillCatchupQueue(t *testing.T, claim *store.Claim, target int64) {
	t.Helper()
	db, err := claim.Open(contract.SystemClock{}, nil)
	must(t, err)
	must(t, db.Close())
	raw, err := sql.Open("sqlite", claim.File())
	must(t, err)
	defer raw.Close()
	// Synthetic payload pages make transfer cost independent of planner load.
	_, err = raw.Exec("PRAGMA journal_mode=OFF; CREATE TABLE catchup_fixture (payload BLOB)")
	must(t, err)
	var pages, pageSize int64
	must(t, raw.QueryRow("PRAGMA page_size").Scan(&pageSize))
	for {
		must(t, raw.QueryRow("PRAGMA page_count").Scan(&pages))
		if left := target - pages*pageSize; left > pageSize {
			_, err = raw.Exec("INSERT INTO catchup_fixture VALUES (zeroblob(?))", min(left-pageSize, 4<<20))
			must(t, err)
			continue
		}
		break
	}
	t.Logf("generated queue database: %d bytes", pages*pageSize)
}

func catchupProxy(t *testing.T, destination string) (string, <-chan chan bool, *atomic.Int32) {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	must(t, err)
	done := make(chan struct{})
	t.Cleanup(func() { close(done); listener.Close() })
	transfers := make(chan chan bool)
	count := new(atomic.Int32)
	bridge := func(in net.Conn) {
		defer in.Close()
		out, err := net.Dial("tcp", destination)
		if err != nil {
			return
		}
		defer out.Close()
		closed := make(chan struct{})
		defer close(closed)
		go func() {
			select {
			case <-done:
				in.Close()
				out.Close()
			case <-closed:
			}
		}()
		go func() { io.Copy(in, out); in.Close() }()
		reader := bufio.NewReader(in)
		decoder := codec.NewDecoder(reader, &codec.MsgpackHandle{})
		for {
			kind, err := reader.ReadByte()
			if err != nil {
				return
			}
			var body codec.Raw
			if err := decoder.Decode(&body); err != nil {
				return
			}
			if _, err := out.Write(append([]byte{kind}, body...)); err != nil {
				return
			}
			if kind == 2 { // HashiCorp Raft's InstallSnapshot RPC discriminator
				break
			}
		}
		if _, err := io.CopyN(out, reader, 32<<10); err != nil {
			return
		}
		count.Add(1)
		resume := make(chan bool, 1)
		select {
		case transfers <- resume:
		case <-done:
			return
		}
		select {
		case keep := <-resume:
			if !keep {
				return
			}
		case <-done:
			return
		}
		io.Copy(out, reader)
	}
	go func() {
		for {
			in, err := listener.Accept()
			if err != nil {
				return
			}
			go bridge(in)
		}
	}()
	return listener.Addr().String(), transfers, count
}
