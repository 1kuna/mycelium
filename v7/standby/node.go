// Package standby keeps whole copies of the plain SQLite queue on other
// machines, one of which takes over when the queue's machine dies (#1176).
//
// The queue decides as it would alone. After each commit the pages it changed
// go into a replicated log (hashicorp/raft). No reply leaves the machine until
// a majority has synced everything the queue had decided by then, so nobody
// ever saw a decision that did not survive. A machine that stops leading exits.
// Its next start drops the WAL, and the log brings its file to what the
// majority kept.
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
	DB string // the queue database; the log is kept in Dir(DB)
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

// Dir is where a member keeps its log beside the queue database db.
func Dir(db string) string { return filepath.Join(filepath.Dir(db), store.StandbyDir) }

func logPath(db string) string { return filepath.Join(Dir(db), "log.db") }
func idPath(db string) string  { return filepath.Join(Dir(db), "id") }

// Node is one machine's member.
type Node struct {
	Raft *raft.Raft
	cfg  Config
	file *pageFile
	logs *raftLog
	stop context.CancelFunc

	queue chan store.Pages // shipped, not yet in the log
	mu    sync.Mutex
	moved sync.Cond
	sent  uint64 // commits handed over
	kept  uint64 // of those, on a majority
	hold  bool   // new commits wait: the queue is moving
	err   error  // why the queue here must end

	failed  chan struct{}
	traffic Traffic
}

// Traffic counts what was shipped.
type Traffic struct{ Commits, Bytes, Packed uint64 }

func (n *Node) Shipped() Traffic { n.mu.Lock(); defer n.mu.Unlock(); return n.traffic }

// Seeded reports whether the queue at db already has a log.
func Seeded(db string) bool {
	_, err := os.Stat(filepath.Join(Dir(db), baseName))
	return !errors.Is(err, os.ErrNotExist)
}

// Seed makes the queue database the first copy of a group of one. The caller
// has opened and closed it, so it is whole and nobody has it open.
func Seed(c Config) error {
	dir := Dir(c.DB)
	if info, err := os.Stat(c.DB + "-wal"); err == nil && info.Size() != 0 {
		return fmt.Errorf("standby: %s is open elsewhere", c.DB)
	}
	// Without a base, what is there comes from a seeding that was cut short.
	if err := os.RemoveAll(dir); err != nil {
		return err
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	if err := syncFile(c.DB); err != nil {
		return err
	}
	if c.ID == "" {
		c.ID = rand.Text()
	}
	if err := localfs.WriteDurable(idPath(c.DB), []byte(c.ID)); err != nil {
		return err
	}
	logs, err := openLog(logPath(c.DB))
	if err != nil {
		return err
	}
	if err := errors.Join(logs.SetUint64([]byte("CurrentTerm"), 1), logs.Close()); err != nil {
		return err
	}
	b := baseStore{db: c.DB}
	return b.save(raft.SnapshotMeta{Version: raft.SnapshotVersionMax, ID: "1", Index: 1, Term: 1, ConfigurationIndex: 1,
		Configuration: raft.Configuration{Servers: []raft.Server{{ID: raft.ServerID(c.ID), Address: raft.ServerAddress(c.Listen)}}}})
}

func syncFile(path string) error {
	f, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		return err
	}
	return errors.Join(f.Sync(), f.Close())
}

// Start opens the member. What an earlier leader's WAL held is dropped: it is
// in the log if it counted.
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
	if err := os.MkdirAll(Dir(c.DB), 0o700); err != nil {
		return nil, err
	}
	if c.ID == "" {
		id, err := os.ReadFile(idPath(c.DB))
		if err != nil {
			return nil, err
		}
		c.ID = string(id)
	}
	for _, s := range []string{"-wal", "-shm"} {
		if err := os.Remove(c.DB + s); err != nil && !errors.Is(err, os.ErrNotExist) {
			return nil, err
		}
	}
	n := &Node{cfg: c, queue: make(chan store.Pages, 1024), failed: make(chan struct{}), file: &pageFile{path: c.DB}}
	n.moved.L = &n.mu
	if err := n.file.open(); err != nil {
		return nil, err
	}
	var err error
	if n.logs, err = openLog(logPath(c.DB)); err != nil {
		n.file.f.Close()
		return nil, err
	}
	rc := raft.DefaultConfig()
	rc.LocalID = raft.ServerID(c.ID)
	rc.HeartbeatTimeout, rc.ElectionTimeout, rc.LeaderLeaseTimeout = c.Silence, c.Silence, c.Silence*3/4
	rc.CommitTimeout = 50 * time.Millisecond
	rc.BatchApplyCh = true
	rc.SnapshotInterval, rc.SnapshotThreshold = 24*365*time.Hour, 1<<62 // based and follow decide
	rc.TrailingLogs = c.Trailing
	rc.NoSnapshotRestoreOnStart = true // the file is the snapshot
	rc.LogLevel = "WARN"
	rc.LogOutput = log.Writer()
	var trans raft.Transport
	if c.Listen == "" {
		_, trans = raft.NewInmemTransport("")
	} else if trans, err = raft.NewTCPTransport(c.Listen, nil, 3, 5*time.Second, log.Writer()); err != nil {
		return nil, errors.Join(err, n.logs.Close(), n.file.f.Close())
	}
	if n.Raft, err = raft.NewRaft(rc, n.file, n.logs, n.logs, &baseStore{db: c.DB}, trans); err != nil {
		if t, ok := trans.(io.Closer); ok {
			t.Close()
		}
		return nil, errors.Join(err, n.logs.Close(), n.file.f.Close())
	}
	var ctx context.Context
	ctx, n.stop = context.WithCancel(context.Background())
	go n.follow(ctx)
	if c.Started != nil {
		c.Started(n)
	}
	return n, nil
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

// Lead waits until this machine leads and its file holds everything the
// majority kept. From here the queue on this machine writes the file.
func (n *Node) Lead(ctx context.Context) (*store.Shipping, error) {
	for leads := false; !leads; {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case leads = <-n.Raft.LeaderCh():
		}
	}
	term := n.Raft.CurrentTerm()
	if err := n.Raft.Barrier(0).Error(); err != nil {
		return nil, err
	}
	n.file.lead(term)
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
	return &store.Shipping{Ship: n.ship, Settle: n.Settle, Based: n.based}, nil
}

// ship runs under the queue's lock, so it only hands the pages over. A
// thousand commits may wait for the log before the queue does.
func (n *Node) ship(p store.Pages) error {
	n.mu.Lock()
	for n.hold && n.err == nil {
		n.moved.Wait()
	}
	err := n.err
	if err == nil {
		n.sent++
	}
	n.mu.Unlock()
	if err != nil {
		return err
	}
	select {
	case n.queue <- p:
		return nil
	case <-n.failed:
		return n.Err()
	}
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
			for raw := range encode(p) {
				packed += len(raw)
				c = append(c, n.Raft.Apply(raw, 0))
			}
			n.mu.Lock()
			n.traffic.Commits++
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

// Settle returns a wait for everything shipped so far to be kept.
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

// based says that the database file holds everything shipped, synced.
func (n *Node) based() error {
	n.file.baseHere(true)
	defer n.file.baseHere(false)
	if err := n.Raft.Snapshot().Error(); err != nil && !errors.Is(err, raft.ErrNothingNewToSnapshot) {
		log.Printf("standby: the log keeps its length: %v", err)
	}
	return nil
}

// follow moves a standby's own starting point along.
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
	path := filepath.Join(Dir(n.cfg.DB), "probe")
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
	n.stop()
	n.fail(errors.New("closed"))
	ended := make(chan error, 1)
	go func() { ended <- n.Raft.Shutdown().Error() }()
	select {
	case err := <-ended:
		return errors.Join(err, n.logs.Close(), n.file.close())
	case <-time.After(time.Second):
		// Raft still waits for a machine it can't reach. The process ends now,
		// as in a power cut, which the log and the file are made for.
		return nil
	}
}

// End turns a group of one back into a plain queue: its file takes everything
// the log holds, and the log goes.
func End(ctx context.Context, db string) error {
	if !Seeded(db) {
		return os.RemoveAll(Dir(db)) // what a seeding or an ending left when it was cut short
	}
	b := baseStore{db: db}
	all, err := b.List()
	if err != nil {
		return err
	}
	if len(all[0].Configuration.Servers) != 1 {
		return errors.New("standby: other machines hold copies of this queue; remove them first")
	}
	n, err := Start(Config{DB: db, Silence: 200 * time.Millisecond})
	if err != nil {
		return err
	}
	if !n.alone() {
		return errors.Join(errors.New("standby: other machines hold copies of this queue; remove them first"), n.Close())
	}
	_, err = n.Lead(ctx)
	if err = errors.Join(err, n.Close()); err != nil {
		return err
	}
	if err := syncFile(db); err != nil {
		return err
	}
	if err := localfs.RenameDurable(filepath.Join(Dir(db), baseName), filepath.Join(Dir(db), "ended")); err != nil {
		return err
	}
	return os.RemoveAll(Dir(db))
}
