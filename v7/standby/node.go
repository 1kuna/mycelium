// Package standby keeps whole copies of the plain SQLite queue on other
// machines, one of which takes over when the queue's machine dies (#1176).
//
// The queue decides as it would alone. After each commit the pages it changed
// go into a replicated log (hashicorp/raft). No reply leaves the machine until
// a majority has synced everything the queue had decided by then, so nobody
// ever saw a decision that did not survive. A machine that stops leading exits.
//
// Every member keeps a copy that only this log writes, with a checksum for each
// page. The queue's own database is made from that copy at each start, after
// every page was found to be what the log left. What becomes of the database
// after a crash, or what another program does to it, therefore changes nothing.
package standby

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/hashicorp/raft"

	"mycelium/v7/localfs"
	"mycelium/v7/store"
)

// Config is one member.
type Config struct {
	ID string // empty for the one its first start chose
	// Queue is this machine's queue, claimed. Its log is kept beside it. A
	// started member releases it when it has closed.
	Queue *store.Claim
	// Listen is this member's address for the others. A group of one has none.
	Listen string
	// Joins says that this machine gets its copy from a group that exists.
	Joins bool
	// Started sees the member before it leads.
	Started func(*Node)
	// Silence is how long a leader may be unheard before others elect one.
	Silence time.Duration
	// Stall is how long the leader's disk may take over one small file.
	Stall time.Duration
	// Trailing entries are kept for a machine that was away. One that missed
	// more gets a whole copy.
	Trailing uint64
}

const (
	defaultSilence  = 2 * time.Second
	defaultStall    = 5 * time.Second
	defaultTrailing = 2048
)

func logPath(q *store.Claim) string { return filepath.Join(q.Dir(), "log.db") }
func idPath(q *store.Claim) string  { return filepath.Join(q.Dir(), "id") }

// Node is one machine's member.
type Node struct {
	Raft *raft.Raft
	cfg  Config
	file *pageFile
	logs *raftLog
	stop context.CancelFunc

	queue chan store.Pages // committed, not yet in the log
	mu    sync.Mutex
	moved sync.Cond
	sent  uint64 // commits begun
	kept  uint64 // of those, on a majority
	hold  bool   // new commits wait: the queue is moving
	err   error  // why the queue here must end

	failed  chan struct{}
	traffic Traffic
}

// Traffic counts what was shipped.
type Traffic struct{ Commits, Bytes, Packed uint64 }

func (n *Node) Shipped() Traffic { n.mu.Lock(); defer n.mu.Unlock(); return n.traffic }

// Seed makes the queue database the first copy of a group of one. The caller
// has cleared the folder (store.Claim.Plain) and opened and closed the
// database, so it is whole.
func Seed(c Config) error {
	if err := c.Queue.MakeDir(); err != nil {
		return err
	}
	if c.ID == "" {
		c.ID = rand.Text()
	}
	if err := localfs.WriteDurable(idPath(c.Queue), []byte(c.ID)); err != nil {
		return err
	}
	logs, err := openLog(logPath(c.Queue))
	if err != nil {
		return err
	}
	if err := errors.Join(logs.SetUint64([]byte("CurrentTerm"), 1), logs.Close()); err != nil {
		return err
	}
	seen := summing{copyState: copyState{Copy: "1"}}
	f, err := os.Open(c.Queue.File())
	if err != nil {
		return err
	}
	_, err = io.Copy(&seen, f)
	state, ended := seen.state()
	if err := errors.Join(err, ended, f.Close()); err != nil {
		return err
	}
	b := baseStore{queue: c.Queue}
	if err := b.save(base{raft.SnapshotMeta{Version: raft.SnapshotVersionMax, ID: "1", Index: 1, Term: 1, ConfigurationIndex: 1,
		Configuration: raft.Configuration{Servers: []raft.Server{{ID: raft.ServerID(c.ID), Address: raft.ServerAddress(c.Listen)}}}}, state}); err != nil {
		return err
	}
	return c.Queue.Ship(state.Copy)
}

// Start opens the member. What only an earlier leader's database held is
// dropped: it is in the log if it counted.
func Start(c Config) (*Node, error) {
	if c.Silence == 0 {
		c.Silence = defaultSilence
	}
	if c.Stall == 0 {
		c.Stall = defaultStall
	}
	if c.Trailing == 0 {
		c.Trailing = defaultTrailing
	}
	if c.Joins {
		if err := c.Queue.Join(); err != nil {
			return nil, err
		}
	} else if shipped, err := c.Queue.Shipped(); err != nil {
		return nil, err
	} else if !shipped {
		return nil, errors.New("standby: this queue has no log")
	}
	if c.ID == "" {
		id, err := os.ReadFile(idPath(c.Queue))
		if err != nil {
			return nil, err
		}
		c.ID = string(id)
	}
	n := &Node{cfg: c, queue: make(chan store.Pages, 1024), failed: make(chan struct{}), file: &pageFile{queue: c.Queue}}
	n.moved.L = &n.mu
	starts := &baseStore{queue: c.Queue, live: n.file}
	at, err := starts.load()
	if err != nil {
		return nil, err
	}
	if n.logs, err = openLog(logPath(c.Queue)); err != nil {
		return nil, err
	}
	if at != nil {
		err = damaged(n.resume(*at), at.Configuration.Servers)
	}
	if err != nil {
		return nil, errors.Join(err, n.logs.Close(), n.file.close())
	}
	rc := raft.DefaultConfig()
	rc.LocalID = raft.ServerID(c.ID)
	rc.HeartbeatTimeout, rc.ElectionTimeout, rc.LeaderLeaseTimeout = c.Silence, c.Silence, c.Silence*3/4
	rc.CommitTimeout = 50 * time.Millisecond
	rc.BatchApplyCh = true
	rc.SnapshotInterval, rc.SnapshotThreshold = 24*365*time.Hour, 1<<62 // follow decides
	rc.TrailingLogs = c.Trailing
	rc.NoSnapshotRestoreOnStart = true // the file is the snapshot
	rc.LogLevel = "WARN"
	rc.LogOutput = log.Writer()
	var trans raft.Transport
	if c.Listen == "" {
		_, trans = raft.NewInmemTransport("")
	} else if trans, err = raft.NewTCPTransport(c.Listen, nil, 3, 5*time.Second, log.Writer()); err != nil {
		return nil, errors.Join(err, n.logs.Close(), n.file.close())
	}
	if n.Raft, err = raft.NewRaft(rc, n.file, n.logs, n.logs, starts, trans); err != nil {
		if t, ok := trans.(io.Closer); ok {
			t.Close()
		}
		return nil, errors.Join(err, n.logs.Close(), n.file.close())
	}
	var ctx context.Context
	ctx, n.stop = context.WithCancel(context.Background())
	go n.follow(ctx)
	go n.prove(ctx)
	if c.Started != nil {
		c.Started(n)
	}
	return n, nil
}

// damaged says what to do instead of what store.ErrCorrupt advises, if other
// machines hold what a backup would lack.
func damaged(err error, members []raft.Server) error {
	if errors.Is(err, store.ErrCorrupt) && len(members) > 1 {
		err = fmt.Errorf("other machines hold this queue too, so take a new copy from one of them and not from a backup: %w", err)
	}
	return err
}

// resume takes the copy that an earlier run left here.
func (n *Node) resume(at base) error {
	term, err := n.logs.GetUint64([]byte("CurrentTerm"))
	if err != nil {
		return err
	}
	if term < at.Term {
		return fmt.Errorf("%w: %s is not the log that belongs to this copy", store.ErrCorrupt, logPath(n.cfg.Queue))
	}
	last, err := n.logs.prove(at.Index)
	if err != nil {
		return err
	}
	if last > at.Index {
		n.file.until = last
	}
	if err := n.file.open(at); err != nil {
		return err // and leave the folder as it is
	}
	return removeOthers(n.cfg.Queue, at.Copy)
}

// Failed is closed once the queue on this machine must end. Err says why.
func (n *Node) Failed() <-chan struct{} { return n.failed }

func (n *Node) Err() error { n.mu.Lock(); defer n.mu.Unlock(); return n.err }

func (n *Node) fail(err error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.err == nil {
		n.err = err
		close(n.failed)
		n.moved.Broadcast()
	}
}

// lead waits until this machine leads and its copy holds everything the
// majority kept.
func (n *Node) lead(ctx context.Context) error {
	for leads := false; !leads; {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-n.failed:
			return n.Err()
		case leads = <-n.Raft.LeaderCh():
		}
	}
	term := n.Raft.CurrentTerm()
	if err := n.Raft.Barrier(0).Error(); err != nil {
		return err
	}
	n.file.lead(term)
	return nil
}

// Lead waits until this machine may run the queue, and makes the database that
// the queue then works on. It returns store.ErrCorrupt if the copy here is not
// what the log left.
func (n *Node) Lead(ctx context.Context) (*store.Shipping, error) {
	if err := n.lead(ctx); err != nil {
		return nil, err
	}
	file, err := n.file.run()
	if err != nil {
		return nil, damaged(err, n.Raft.GetConfiguration().Configuration().Servers)
	}
	go func() {
		for leads := range n.Raft.LeaderCh() {
			if !leads {
				n.fail(errors.New("another machine runs the queue"))
				return
			}
		}
	}()
	pending := make(chan sentCommit, cap(n.queue))
	go n.append(pending)
	go n.settle(pending)
	go n.watchDisk()
	return &store.Shipping{File: file, Begin: n.begin, Settle: n.Settle}, nil
}

// begin runs under the queue's lock before each commit, which is then handed
// over. A thousand may wait for the log before the queue does.
func (n *Node) begin() (func(store.Pages, error) error, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	for n.hold && n.err == nil {
		n.moved.Wait()
	}
	if n.err != nil {
		return nil, n.err
	}
	n.sent++
	return func(p store.Pages, err error) error {
		if err != nil {
			n.fail(err)
			return err
		}
		select {
		case n.queue <- p: // without pages too: it was counted
			return nil
		case <-n.failed:
			return n.Err()
		}
	}, nil
}

// sentCommit is one commit in the log, as one or more entries.
type sentCommit []raft.ApplyFuture

func (n *Node) append(pending chan<- sentCommit) {
	for {
		select {
		case <-n.failed:
			return
		case p := <-n.queue:
			var c sentCommit
			packed := 0
			for raw := range encode(p) { // none for a commit without pages
				packed += len(raw)
				c = append(c, n.Raft.Apply(raw, 0))
			}
			n.mu.Lock()
			if packed > 0 {
				n.traffic.Commits++
			}
			n.traffic.Bytes += uint64(len(p.Data))
			n.traffic.Packed += uint64(packed)
			n.mu.Unlock()
			select {
			case pending <- c:
			case <-n.failed:
				return
			}
		}
	}
}

func (n *Node) settle(pending <-chan sentCommit) {
	for {
		select {
		case <-n.failed:
			return
		case c := <-pending:
			for _, f := range c {
				if err := f.Error(); err != nil {
					n.fail(fmt.Errorf("a decision did not reach a majority: %w", err))
					return // nothing after it settles either
				}
			}
			n.mu.Lock()
			n.kept++
			n.moved.Broadcast()
			n.mu.Unlock()
		}
	}
}

// Settle returns a wait for every commit begun so far to be kept.
func (n *Node) Settle() func() error {
	n.mu.Lock()
	want := n.sent
	n.mu.Unlock()
	return func() error {
		n.mu.Lock()
		defer n.mu.Unlock()
		for n.kept < want && n.err == nil {
			n.moved.Wait()
		}
		return n.err
	}
}

// Confirm returns once a majority has everything decided before the call and
// agreed during it that this machine still leads. Whatever the queue tells
// anyone, or does that can't be undone, comes after it.
func (n *Node) Confirm() error {
	leads := n.Raft.VerifyLeader()
	if err := n.Settle()(); err != nil {
		return err
	}
	return leads.Error()
}

// proveEvery is how often a standby reads its whole copy again. A leader's was
// read when it began to lead.
const proveEvery = 24 * time.Hour

// prove finds damage in a standby's copy before the queue needs that copy.
func (n *Node) prove(ctx context.Context) {
	defer localfs.BackgroundIO()()
	for next := 5 * time.Second; ; {
		select {
		case <-ctx.Done():
			return
		case <-time.After(next):
		}
		if n.Raft.State() == raft.Leader || !n.file.proven() {
			next = 5 * time.Second
			continue
		}
		next = proveEvery
		if err := n.file.copyTo(io.Discard, func(start time.Time, size int) error { return store.Yield(ctx, start, int64(size)) }); err != nil && ctx.Err() == nil {
			n.fail(damaged(err, n.Raft.GetConfiguration().Configuration().Servers))
			return
		}
	}
}

// follow moves the starting point along.
func (n *Node) follow(ctx context.Context) {
	for t := time.NewTicker(5 * time.Second); ; {
		select {
		case <-ctx.Done():
			t.Stop()
			return
		case <-t.C:
		}
		if n.file.due() {
			if err := n.Raft.Snapshot().Error(); err != nil && !errors.Is(err, raft.ErrNothingNewToSnapshot) {
				log.Printf("standby: %v", err)
			}
		}
	}
}

// alone reports whether nobody else could take over.
func (n *Node) alone() bool {
	f := n.Raft.GetConfiguration()
	voters := 0
	if f.Error() == nil {
		for _, s := range f.Configuration().Servers {
			if s.Suffrage == raft.Voter {
				voters++
			}
		}
	}
	return voters < 2
}

// watchDisk ends a leader whose disk no longer takes a small file. It would
// still be heard, so nobody else would take over. The process ends at once:
// closing anything would wait for the same disk.
func (n *Node) watchDisk() {
	path := filepath.Join(n.cfg.Queue.Dir(), "probe")
	done := make(chan error, 1)
	for {
		go func() { done <- probe(path) }()
		stalled := time.NewTimer(n.cfg.Stall)
		var err error
		select {
		case <-n.failed:
			stalled.Stop()
			return
		case err = <-done:
			stalled.Stop()
		case <-stalled.C:
			if n.alone() {
				err = <-done // waiting is all there is
			} else {
				log.Printf("standby: the queue's disk took no write in %s; another machine takes over", n.cfg.Stall)
				os.Exit(1)
			}
		}
		if err != nil && !n.alone() {
			n.fail(fmt.Errorf("the queue's disk takes no writes: %w", err))
			return
		}
		select {
		case <-n.failed:
			return
		case <-time.After(time.Second):
		}
	}
}

// probe needs new room, so a full disk fails it too.
func probe(path string) error {
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	_, err = f.Write(make([]byte, 64<<10))
	return errors.Join(err, f.Sync(), f.Close(), os.Remove(path))
}

// Move hands the queue to another member. New decisions wait meanwhile. The
// caller then exits.
func (n *Node) Move() error {
	n.mu.Lock()
	n.hold = true
	n.mu.Unlock()
	err := n.Settle()()
	if err == nil {
		err = n.Raft.LeadershipTransfer().Error()
	}
	if err != nil {
		n.mu.Lock()
		n.hold = false
		n.moved.Broadcast()
		n.mu.Unlock()
	}
	return err
}

// Close ends the member. The queue on this machine has closed its database.
func (n *Node) Close() error {
	ended, err := n.end()
	if ended {
		err = errors.Join(err, n.cfg.Queue.Close())
	}
	return err
}

func (n *Node) end() (bool, error) {
	n.stop()
	n.fail(errors.New("closed"))
	ended := make(chan error, 1)
	go func() { ended <- n.Raft.Shutdown().Error() }()
	select {
	case err := <-ended:
		return true, errors.Join(err, n.logs.Close(), n.file.close())
	case <-time.After(time.Second):
		// Raft still waits for a machine it can't reach. The process ends now,
		// as in a power cut, which the log and the file are made for.
		return false, nil
	}
}

var errCopies = errors.New("standby: other machines hold copies of this queue; remove them first")

// End turns a group of one back into a plain queue: its file takes everything
// the log holds, and the log goes. The caller keeps the claim.
func End(ctx context.Context, q *store.Claim) error {
	shipped, err := q.Shipped()
	if err != nil {
		return err
	}
	if !shipped {
		return q.Plain("")
	}
	at, err := (&baseStore{queue: q}).load()
	if err != nil {
		return err
	}
	if at == nil || len(at.Configuration.Servers) != 1 {
		return errCopies
	}
	n, err := Start(Config{Queue: q, Silence: 200 * time.Millisecond})
	if err != nil {
		return err
	}
	if n.alone() {
		if err = n.lead(ctx); err == nil {
			err = n.file.copyTo(io.Discard, nil)
		}
	} else {
		err = errCopies
	}
	ended, failed := n.end()
	if err = errors.Join(err, failed); err == nil && !ended {
		err = errors.New("standby: the log did not close")
	}
	if err != nil {
		return err
	}
	return q.Plain(n.file.f.Name())
}
