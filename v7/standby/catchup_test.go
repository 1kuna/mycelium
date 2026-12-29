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

// The test uses three real Raft members and databases on loopback. The proxy
// gates only snapshot RPCs, leaving votes, writes, and heartbeats alone.
func TestSnapshotCatchup(t *testing.T) {
	trailing, size := 16, int64(8<<20)
	if os.Getenv("MYCE_FULL_CATCHUP_TEST") == "1" {
		trailing, size = defaultTrailing, 713216*4096
	}
	baseline := os.Getenv("MYCE_CATCHUP_BASELINE") == "1"
	home := Config{ID: "home", Listen: address(t), Queue: take(t, t.TempDir()), Trailing: uint64(trailing)}
	fillCatchupQueue(t, home.Queue, size)
	seed(t, home)
	start := func(c Config) *queue {
		n, err := Start(c)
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
	lead := start(home)
	lead.lead(t)
	if !baseline && size < 1<<30 {
		b := lead.logs.base
		b.mu.Lock()
		b.room = func() bool { return true }
		b.mu.Unlock()
	}
	join := func(id string) *queue {
		q := start(Config{ID: id, Listen: address(t), Queue: take(t, t.TempDir()), Joins: true, Trailing: uint64(trailing)})
		q.Admit(lead.Raft.CurrentTerm())
		return q
	}
	add := func(q *queue, destination string) {
		must(t, lead.Raft.AddVoter(q.ID(), raft.ServerAddress(destination), 0, 0).Error())
	}
	peer := join("peer")
	add(peer, peer.cfg.Listen)
	waitCaughtUp(t, lead, peer)

	var ids []string
	submit := func(count int) {
		for range count {
			id := fmt.Sprintf("job-%06d", len(ids))
			_, err := lead.db.Write(func(tx *store.Tx) error {
				return tx.PutJob(&store.Job{ID: id, Spec: contract.Spec{Project: "lab", SubmissionKey: id}, State: contract.StateQueued})
			})
			must(t, err)
			ids = append(ids, id)
		}
		must(t, lead.Confirm())
	}
	var recovering Config
	if size >= 1<<30 {
		old := join("lost-wal")
		add(old, old.cfg.Listen)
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
	next := start(recovering)
	next.Admit(lead.Raft.CurrentTerm())
	at, transfers, copies := catchupProxy(t, next.cfg.Listen)
	add(next, at)

	for round := 1; ; round++ {
		var resume chan bool
		select {
		case resume = <-transfers:
		case <-time.After(time.Minute):
			t.Fatal("no full snapshot reached the recovering member")
		}
		first := lead.Raft.LastIndex()
		start, err := lead.logs.base.load()
		must(t, err)
		submit(trailing + 32)
		err = lead.Raft.Snapshot().Error()
		if err != nil && !strings.HasSuffix(err.Error(), raft.ErrNothingNewToSnapshot.Error()) {
			t.Fatal(err)
		}
		now, errAt := lead.logs.base.load()
		must(t, errAt)
		if !baseline && now.Index != start.Index {
			t.Fatalf("starting point moved from %d to %d during transfer", start.Index, now.Index)
		}
		t.Logf("full copy %d held across %d new entries and %d confirmed jobs, compaction: %v", round, lead.Raft.LastIndex()-first, trailing+32, err)
		resume <- true
		if !baseline || round == 2 {
			break
		}
	}

	if baseline {
		select {
		case <-transfers:
			t.Logf("full copy %d started with follower applied %d and leader last %d", copies.Load(), next.Raft.AppliedIndex(), lead.Raft.LastIndex())
		case <-time.After(2 * time.Minute):
			t.Fatal("baseline did not need a third full copy")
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
	meta, interrupted, err := lead.logs.base.Open("")
	must(t, err)
	defer interrupted.Close()
	submit(trailing + 32)
	waitCaughtUp(t, lead, next)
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
	var resume chan bool
	select {
	case resume = <-transfers:
	case <-time.After(time.Minute):
		t.Fatal("no second stream to abort")
	}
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
	if size < 1<<30 {
		checkRetentionDiskFloor(t, lead)
		checkRetentionMembership(t, lead, peer)
	}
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
				return fmt.Errorf("confirmed job %q missing after takeover", id)
			}
		}
		return nil
	}))
	t.Logf("page checksums matched and all %d confirmed job IDs survived takeover", len(ids))
	if size >= 1<<30 {
		free, total, err := localfs.Usage(next.cfg.Queue.Dir())
		must(t, err)
		t.Logf("lab volume used %d of %d bytes after takeover", total-free, total)
	}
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

func checkRetentionMembership(t *testing.T, lead, peer *queue) {
	t.Helper()
	b := lead.logs.base
	_, stream, err := b.Open("")
	must(t, err)
	defer stream.Close()
	b.mu.Lock()
	held := b.holding()
	b.mu.Unlock()
	must(t, lead.Raft.DemoteVoter(peer.ID(), 0, 0).Error())
	b.mu.Lock()
	released := !b.holding()
	b.mu.Unlock()
	must(t, lead.Raft.AddVoter(peer.ID(), raft.ServerAddress(peer.cfg.Listen), 0, 0).Error())
	if !held || !released {
		t.Fatalf("membership changed retention: held=%t released=%t", held, released)
	}
}

func checkRetentionDiskFloor(t *testing.T, lead *queue) {
	t.Helper()
	b := lead.logs.base
	_, stream, err := b.Open("")
	must(t, err)
	defer stream.Close()
	b.mu.Lock()
	held := b.holding()
	room := b.room
	b.room = func() bool { return false }
	released := !b.holding()
	b.room = room
	stayedReleased := !b.holding()
	b.mu.Unlock()
	if !held || !released || !stayedReleased {
		t.Fatalf("disk floor changed retention: held=%t released=%t stayed released=%t", held, released, stayedReleased)
	}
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
