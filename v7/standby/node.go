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
	"bytes"
	"context"
	"crypto/rand"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	mrand "math/rand/v2"
	"net"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/hashicorp/raft"

	"mycelium/v7/contract"
	"mycelium/v7/localfs"
	"mycelium/v7/store"
)

// Config is one member.
type Config struct {
	ID string // empty for the one its first start chose
	// Machine begins the ID that a first start chooses.
	Machine string
	// Queue is this machine's queue, claimed. Its log is kept beside it. A
	// started member releases it when it has closed.
	Queue *store.Claim
	// Listen is where this member hears the others.
	Listen string
	// Identity is the queue's own, which every member holds. Without it the
	// link is plain, for the lab.
	Identity *tls.Certificate
	// Joins says that this machine gets its copy from a group that exists.
	Joins bool
	// Started sees the member before it leads.
	Started func(*Node)
	// Lacks says what this machine is missing to run the queue in file, if
	// anything. Another member then leads.
	Lacks func(file string) error
	// Key returns the key to the copies, if this machine keeps it on disk.
	Key func() string
	// Silence is how long a leader may be unheard before others elect one.
	Silence time.Duration
	// Stall is how long the leader's disk may go without completing a probe
	// or a chunk of the working copy.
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

func (c Config) newID() string {
	if c.ID != "" {
		return c.ID
	}
	return c.Machine + "/" + rand.Text()
}

func logPath(q *store.Claim) string { return filepath.Join(q.Dir(), "log.db") }

// idPath holds the name for a release that keeps none in the log.
func idPath(q *store.Claim) string { return filepath.Join(q.Dir(), "id") }

// Node is one machine's member.
type Node struct {
	before tries // when it began to lead
	Raft   *raft.Raft
	cfg    Config
	file   *pageFile
	logs   *raftLog
	stop   context.CancelFunc
	disk   sync.WaitGroup
	beatMu sync.Mutex // orders heartbeat registration with shutdown
	beats  sync.WaitGroup

	queue chan store.Pages // committed, not yet in the log
	mu    sync.Mutex
	moved sync.Cond
	sent  uint64 // commits begun
	kept  uint64 // of those, on a majority
	hold  bool   // new commits wait: the queue is moving
	err   error  // why the queue here must end

	failed  chan struct{}
	traffic Traffic

	trans        raft.Transport
	asks         asks
	link         *link // nil in the lab
	serving      chan struct{}
	probe        func(path string) error
	probing      sync.Mutex // protects pendingProbe
	pendingProbe *diskProbe

	floor  atomic.Uint64  // see Admit
	bad    atomic.Bool    // this copy isn't the queue's: see spoil
	same   atomic.Bool    // a leader found it to be
	passed bool           // it handed the lead on once because nobody had compared it
	lacks  string         // why it last couldn't run the queue
	gave   time.Time      // when it last handed the lead on for that
	run    store.Shipping // what this leader works on
}

// Traffic counts what was shipped.
type Traffic struct{ Commits, Bytes uint64 }

func (n *Node) Shipped() Traffic { n.mu.Lock(); defer n.mu.Unlock(); return n.traffic }

// Seed makes the database in file (store.Claim.Rewrite) the first copy of a
// group of one, and that the queue.
func Seed(c Config, file string) error {
	if err := c.Queue.MakeDir(); err != nil {
		return err
	}
	c.ID = c.newID()
	if err := errors.Join(localfs.WriteDurable(idPath(c.Queue), []byte(c.ID)), SetLineage(c.Queue, rand.Text())); err != nil {
		return err
	}
	logs, err := newLog(c.Queue, c.ID)
	if err != nil {
		return err
	}
	if err := errors.Join(logs.SetUint64([]byte("CurrentTerm"), 1), logs.Close()); err != nil {
		return err
	}
	seen := summing{copyState: copyState{Copy: "1"}}
	f, err := os.Open(file)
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
	return c.Queue.Ship(file, state.Copy)
}

// Start opens the member. What only an earlier leader's database held is
// dropped: it is in the log if it counted.
func Start(c Config) (*Node, error) {
	if c.Joins {
		if err := c.Queue.Join(); err != nil {
			return nil, err
		}
	} else if shipped, err := c.Queue.Shipped(); err != nil {
		return nil, err
	} else if !shipped {
		return nil, errors.New("standby: this queue has no log")
	} else if err := c.Queue.Settled(); err != nil {
		return nil, err
	}
	if c.Joins {
		// A new member names itself once, and keeps the name with its copy.
		if left, err := c.left(); err != nil {
			return nil, err
		} else if !left {
			if err := Forget(c.Queue, hinted(c.Queue).Term); err != nil { // it may have been cut short
				return nil, err
			}
			logs, err := newLog(c.Queue, c.newID())
			if err != nil {
				return nil, err
			}
			if err := logs.Close(); err != nil {
				return nil, err
			}
		}
	}
	// An earlier release noted the members only where a copy was dropped.
	if known, had := c.heard(), hinted(c.Queue); !slices.Equal(known, had.Servers) {
		if err := (hint{had.Term, known}).keep(c.Queue); err != nil {
			return nil, err
		}
	}
	c.fill()
	n := &Node{cfg: c, queue: make(chan store.Pages, 1024), failed: make(chan struct{}), serving: make(chan struct{}), probe: probe}
	if _, err := os.Stat(badPath(c.Queue)); err == nil {
		n.bad.Store(true)
	}
	n.moved.L = &n.mu
	var starts *baseStore
	var err error
	if n.file, n.logs, starts, err = c.files(); err != nil {
		return nil, err
	}
	n.cfg.ID = c.ID
	starts.fail = n.fail
	n.floor.Store(hinted(c.Queue).Term)
	if n.file.lost != nil {
		n.spoil(n.file.lost)
	}
	rc := c.raft()
	var trans raft.Transport
	if c.Listen == "" {
		_, trans = raft.NewInmemTransport("")
	} else {
		var net *raft.NetworkTransport
		if c.Identity == nil {
			net, err = raft.NewTCPTransport(c.Listen, nil, 3, 5*time.Second, log.Writer())
		} else if n.link, err = newLink(c.Listen, *c.Identity, "", func() (string, error) { return Lineage(c.Queue) }); err == nil {
			net = raft.NewNetworkTransport(n.link, 3, 5*time.Second, log.Writer())
		}
		trans = transport{net, n, make(chan raft.RPC)}
	}
	if err != nil {
		return nil, errors.Join(err, n.logs.Close(), n.file.close())
	}
	if n.Raft, err = raft.NewRaft(rc, n.file, n.logs, n.logs, starts, trans); err != nil {
		if t, ok := trans.(io.Closer); ok {
			t.Close()
		}
		return nil, errors.Join(err, n.logs.Close(), n.file.close())
	}
	n.trans = trans
	n.logs.part.Store(n.Raft)
	var ctx context.Context
	ctx, n.stop = context.WithCancel(context.Background())
	if t, ok := trans.(transport); ok {
		go t.hear(ctx)
	}
	n.disk.Go(func() { n.follow(ctx) })
	n.disk.Go(func() { n.prove(ctx) })
	if n.link != nil {
		go n.link.answer(n.roll, n.Servers, c.Key)
	}
	if c.Started != nil {
		c.Started(n)
	}
	return n, nil
}

// transport gives raft what others ask once it's sure that this machine may answer.
type transport struct {
	*raft.NetworkTransport
	n     *Node
	asked chan raft.RPC
}

// LocalAddr is this member's name. Raft shows it to the others, who tell apart by
// it who leads and whom they voted for in a term, not by the ID. It must differ
// from every other member's, also from the one this machine was before. The address
// it listens at doesn't: ":7333" on each.
func (t transport) LocalAddr() raft.ServerAddress { return raft.ServerAddress(t.n.ID()) }

func (t transport) Consumer() <-chan raft.RPC { return t.asked }

func (t transport) SetHeartbeatHandler(do func(raft.RPC)) {
	t.NetworkTransport.SetHeartbeatHandler(func(ask raft.RPC) {
		t.heartbeat(ask, do)
	})
}

func (t transport) heartbeat(ask raft.RPC, do func(raft.RPC)) {
	n := t.n
	n.beatMu.Lock()
	select {
	case <-n.failed:
		n.beatMu.Unlock()
		ask.Respond(nil, raft.ErrRaftShutdown)
		return
	default:
		n.beats.Add(1)
		n.beatMu.Unlock()
	}
	defer n.beats.Done()
	if err := n.refuses(ask.Command); err != nil {
		ask.Respond(nil, err)
		return
	}
	do(ask)
}

func (t transport) hear(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case ask := <-t.NetworkTransport.Consumer():
			if err := t.n.refuses(ask.Command); err != nil {
				if ask.Reader != nil { // or what comes after the copy isn't understood
					io.Copy(io.Discard, ask.Reader)
				}
				ask.Respond(nil, err)
				continue
			}
			select {
			case t.asked <- ask:
			case <-ctx.Done():
				return
			}
		}
	}
}

// refuses says why this machine doesn't answer another member.
//
// One that lost its log begins anew, but at an address where the others still ask
// the member it was. They take each answer for that one's. That is safe under two
// rules. It votes only once its log names it as a member, since it then has all that
// the old one had confirmed. And it follows no leader from before its loss: another
// may have won since with the old one's vote. See Admit.
func (n *Node) refuses(ask any) error {
	r := n.logs.part.Load()
	if r == nil {
		return errors.New("this machine is only starting")
	}
	var term uint64
	switch ask := ask.(type) {
	case *raft.AppendEntriesRequest:
		if slices.ContainsFunc(ask.Entries, func(e *raft.Log) bool { return e.Type == baseMark }) {
			return errors.New("a leader that lost its place sent no real entry")
		}
		term = ask.Term
	case *raft.InstallSnapshotRequest:
		term = ask.Term
	default: // for a vote, or that it leads
		_, leads := ask.(*raft.TimeoutNowRequest)
		if !slices.ContainsFunc(n.Servers(), func(s raft.Server) bool { return s.ID == n.ID() && (!leads || s.Suffrage == raft.Voter) }) {
			return errors.New("this machine is no member yet")
		}
		return nil
	}
	if floor := n.floor.Load(); r.CurrentTerm() == 0 && (floor == 0 || term < floor) {
		return errors.New("this machine has yet to hear who leads since it began anew")
	}
	return nil
}

// Admit lets a machine that began anew follow the leader of this term and later
// ones. A majority must have confirmed that leader after the loss, without this
// machine. A member that helped a later one to win would have refused.
func (n *Node) Admit(term uint64) { n.floor.CompareAndSwap(0, term) }

func (c Config) raft() *raft.Config {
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
	return rc
}

// newLog puts an empty log and its proof in place of any that is here, for a
// machine with a new name.
func newLog(q *store.Claim, name string) (*raftLog, error) {
	for _, path := range []string{logPath(q), logPath(q) + "-wal", logPath(q) + "-shm", q.Proof()} {
		if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
			return nil, err
		}
	}
	logs, err := openLog(q)
	if err != nil {
		return nil, err
	}
	if err := errors.Join(logs.begin(q.Proof(), name), localfs.SyncParent(logPath(q))); err != nil {
		return nil, errors.Join(err, logs.Close())
	}
	return logs, nil
}

// left reports whether a member's files, or some of them, are here.
func (c Config) left() (bool, error) {
	copies, err := c.Queue.Copies()
	for _, path := range []string{logPath(c.Queue), c.Queue.Proof(), filepath.Join(c.Queue.Dir(), baseName)} {
		if _, bad := os.Stat(path); bad == nil {
			return true, err
		} else if !errors.Is(bad, os.ErrNotExist) {
			err = errors.Join(err, bad)
		}
	}
	return len(copies) != 0, err
}

// files opens what a member keeps, without taking part, and learns its name.
func (c *Config) files() (f *pageFile, logs *raftLog, starts *baseStore, err error) {
	if err := c.Queue.MakeDir(); err != nil { // gone if someone removed it, but not what lies beside it
		return nil, nil, nil, err
	}
	f = &pageFile{queue: c.Queue}
	starts = &baseStore{queue: c.Queue, live: f, room: func() bool { return logHasRoom(c.Queue.Dir()) }}
	if logs, err = openLog(c.Queue); err != nil {
		return nil, nil, nil, damaged(err)
	}
	logs.base, starts.log = starts, logs
	first, err := logs.proven(c.Queue.Proof())
	if first {
		name, bad := os.ReadFile(idPath(c.Queue))
		if bad != nil || len(name) == 0 {
			err = fmt.Errorf("%w: %s is missing or empty", store.ErrCorrupt, idPath(c.Queue))
		} else {
			err = logs.begin(c.Queue.Proof(), string(name))
		}
	}
	if err == nil {
		err = c.named(logs)
	}
	var noted *raft.SnapshotMeta
	if err == nil {
		noted, err = logs.noted()
	}
	if err != nil {
		return nil, nil, nil, errors.Join(damaged(err), logs.Close())
	}
	at, err := starts.load()
	switch {
	case err != nil:
	case at == nil && noted != nil:
		err = fmt.Errorf("%w: %s is missing", store.ErrCorrupt, baseName)
	case at != nil && noted != nil && at.Index < noted.Index: // it is written first
		err = fmt.Errorf("%w: %s is an old one", store.ErrCorrupt, baseName)
	case at != nil:
		err = c.resume(f, logs, *at)
	}
	if err = store.Corrupt(err); errors.Is(err, store.ErrCorrupt) && noted != nil && f.f == nil {
		// What this machine promised is in the log, not in the copy. So it still
		// votes, hands the lead on, and gets a new copy as for any bad one.
		if _, _, bad := logs.prove(base{SnapshotMeta: *noted}); bad == nil {
			starts.noted.Store(noted)
			f.lost, err = err, nil
		}
	}
	if err != nil {
		return nil, nil, nil, errors.Join(damaged(err), logs.Close(), f.close())
	}
	return f, logs, starts, nil
}

// named takes the name from the log, which is proven.
func (c *Config) named(logs *raftLog) error {
	name, err := logs.Get(nameKey)
	if err == nil && len(name) == 0 {
		err = fmt.Errorf("%w: the log has no name", store.ErrCorrupt)
	}
	if err != nil {
		return err
	}
	c.ID = string(name)
	if was, err := os.ReadFile(idPath(c.Queue)); err == nil && bytes.Equal(was, name) {
		return nil
	}
	return localfs.WriteDurable(idPath(c.Queue), name)
}

// damaged says what to do. Only a person can know that no other machine holds
// this queue: the members named here can be out of date.
func damaged(err error) error {
	if err = store.Corrupt(err); errors.Is(err, store.ErrCorrupt) {
		err = fmt.Errorf("this machine's copy of the queue is damaged. If other machines hold the queue, it goes on there with all that was confirmed, and this one needs a new copy from them. \"Send the queue's commits through a log\" in docs/operations.md says what to do: %w", err)
	}
	return err
}

// resume takes the copy that an earlier run left here. It changes nothing until
// it knows that the copy and the log are here.
func (c Config) resume(f *pageFile, logs *raftLog, at base) error {
	last, newer, err := logs.prove(at)
	if err == nil {
		err = f.open(at)
	}
	if err == nil {
		err = logs.follow(&at.SnapshotMeta)
	}
	if err != nil {
		return err
	}
	logs.note(&at.SnapshotMeta) // a crash can come before the one in baseSink.Close
	if last > at.Index {
		f.until, f.newer = last, newer
	}
	c.Queue.EndRuns()
	return removeOthers(c.Queue, at.Copy)
}

func (c *Config) fill() {
	if c.Silence == 0 {
		c.Silence = defaultSilence
	}
	if c.Stall == 0 {
		c.Stall = defaultStall
	}
	if c.Trailing == 0 {
		c.Trailing = defaultTrailing
	}
}

// Known are the members this machine last heard of, read before it takes part.
// If its copy is damaged, they come with the error as far as they can be read.
// The error is os.ErrNotExist on a machine that never had one.
func Known(c Config) (servers []raft.Server, self raft.ServerID, err error) {
	if shipped, err := c.Queue.Shipped(); err != nil {
		return nil, "", err
	} else if !shipped {
		return nil, "", os.ErrNotExist
	}
	if left, err := c.left(); err != nil {
		return nil, "", err
	} else if c.Joins && !left {
		return nil, "", os.ErrNotExist
	}
	c.fill()
	f, logs, base, err := c.files()
	if err != nil {
		return c.heard(), raft.ServerID(c.ID), err
	}
	defer func() { err = errors.Join(err, logs.Close(), f.close()) }()
	_, trans := raft.NewInmemTransport("")
	got, err := raft.GetConfiguration(c.raft(), f, logs, logs, base, trans)
	if len(got.Servers) == 0 { // it began anew and has yet to hear from them
		got.Servers = c.heard()
	}
	return got.Servers, raft.ServerID(c.ID), err
}

// hint is what this machine knows of the group besides its log and its copy.
type hint struct {
	// Term is for Admit, if this machine has yet to follow anyone.
	Term    uint64
	Servers []raft.Server // the members it last heard of
}

func hintPath(q *store.Claim) string { return filepath.Join(q.Dir(), "members") }

func hinted(q *store.Claim) (h hint) {
	raw, err := os.ReadFile(hintPath(q))
	if err != nil || json.Unmarshal(raw, &h) != nil {
		return hint{}
	}
	return h
}

// keep replaces the hint. This machine can do without one, but not with a term
// from before its last loss.
func (h hint) keep(q *store.Claim) error {
	raw, err := json.Marshal(h)
	if err == nil {
		err = localfs.WriteDurable(hintPath(q), raw)
	}
	if err == nil {
		return nil
	}
	log.Printf("standby: %v", err)
	if err := os.Remove(hintPath(q)); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return err
	}
	return localfs.SyncParent(hintPath(q))
}

// heard are the members that anything left of the files here names. Some may
// have left since.
func (c Config) heard() (servers []raft.Server) {
	add := func(more []raft.Server) {
		for _, s := range more {
			if !slices.ContainsFunc(servers, func(was raft.Server) bool { return was.ID == s.ID && was.Address == s.Address }) {
				servers = append(servers, s)
			}
		}
	}
	add(hinted(c.Queue).Servers)
	if at, _ := (&baseStore{queue: c.Queue}).load(); at != nil {
		add(at.Configuration.Servers)
	}
	logs, err := openLog(c.Queue)
	if err != nil {
		return servers
	}
	defer logs.Close()
	last, _, _ := logs.changed()
	add(last)
	return servers
}

// lineage names the group that this machine's copy belongs to. A queue that its
// owner starts from a copy or a backup is another group, even with the same
// machines, and may lack what this one confirmed.
func lineagePath(q *store.Claim) string { return filepath.Join(q.Dir(), "lineage") }

// Lineage of this machine's copy, or "" if it has none yet.
func Lineage(q *store.Claim) (string, error) {
	name, err := os.ReadFile(lineagePath(q))
	if errors.Is(err, os.ErrNotExist) {
		err = nil
	}
	return string(name), err
}

func SetLineage(q *store.Claim, name string) error {
	return localfs.WriteDurable(lineagePath(q), []byte(name))
}

// Forget removes this machine's copy, so that it can begin another. What proves
// its log goes first: a member that forgot its votes must not vote under its name
// again. The group's name stays, and so do the members' addresses, so that a home
// that is cut short here still knows which queue may replace its copy, and where.
// term is for Admit, or 0.
func Forget(q *store.Claim, term uint64) error {
	known := (Config{Queue: q}).heard()
	if err := os.Remove(q.Proof()); err == nil {
		err = localfs.SyncParent(q.Proof())
		if err != nil {
			return err
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if err := (hint{term, known}).keep(q); err != nil {
		return err
	}
	all, err := os.ReadDir(q.Dir())
	if err != nil {
		return err
	}
	for _, e := range all {
		if e.Name() != "lineage" && e.Name() != "members" && e.Name() != store.StandbyMark {
			err = errors.Join(err, os.RemoveAll(filepath.Join(q.Dir(), e.Name())))
		}
	}
	return errors.Join(err, localfs.SyncParent(idPath(q)))
}

// ForgetGroup does so for a queue that no longer runs.
func ForgetGroup(q *store.Claim) error {
	if err := Forget(q, 0); err != nil {
		return err
	}
	return SetLineage(q, "") // last: an old copy without it could join another queue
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

// tries counts how often this machine led without ever serving. It is on disk,
// since the process ends each time.
type tries struct {
	Failed int
	At     time.Time
	Passed bool // it handed the lead on once since
}

func triesPath(q *store.Claim) string { return filepath.Join(q.Dir(), "tries") }

func (c Config) tries() (t tries) {
	if raw, err := os.ReadFile(triesPath(c.Queue)); err == nil {
		json.Unmarshal(raw, &t)
	}
	return t
}

// rests reports that it failed lately. The more often it did, the longer.
func (t tries) rests() bool { return t.Failed > 0 && time.Since(t.At) <= homeAfter<<min(t.Failed, 6) }

// Ready reports whether this machine could run the queue well: its disk has
// room for the database, and it didn't fail at it lately.
func (n *Node) Ready() bool {
	n.file.mu.Lock()
	size := uint64(len(n.file.sums)) * uint64(n.file.pageSize)
	n.file.mu.Unlock()
	return size > 0 && store.RoomFor(size+spareRoom, n.cfg.Queue.Copy("")) == nil && !n.cfg.tries().rests()
}

// Report is what this machine tells the leader of itself.
func (n *Node) Report() Report {
	at := n.file.at()
	return Report{ID: string(n.ID()), Applied: n.Raft.AppliedIndex(), Ready: n.Ready(), Now: time.Now(), At: at.index, Digest: at.digest, Bad: n.bad.Load()}
}

var errDiffers = fmt.Errorf("%w: it differs from the one of the computer that runs the queue. Was this computer's disk put back to an earlier state?", store.ErrCorrupt)

// Compared takes what the leader knows of this copy.
func (n *Node) Compared(copy string) {
	switch copy {
	case contract.CopySame:
		n.same.Store(true)
	case contract.CopyDiffers:
		n.spoil(errDiffers)
	case contract.CopyReplace:
		n.spoil(errDiffers)
		n.fail(errDiffers)
	}
}

func badPath(q *store.Claim) string { return filepath.Join(q.Dir(), "bad") }

// servedKey is where the log keeps the term in which this machine last ran the
// queue.
var servedKey = []byte("Served")

// spoil notes that this copy isn't the queue's. The member goes on: it may have
// one of two votes, and a leader that lost it couldn't send a new copy. It tells
// the leader, who takes the vote away first. Until this copy is gone, also after
// a restart, it hands the lead on whenever it gets it.
func (n *Node) spoil(err error) {
	n.same.Store(false)
	if n.bad.Swap(true) {
		return
	}
	log.Printf("queue: this computer's copy can't be used, so it won't run the queue until it has another: %v", err)
	if err := localfs.WriteDurable(badPath(n.cfg.Queue), []byte(err.Error())); err != nil {
		log.Printf("standby: %v", err)
	}
}

// vouched reports whether this copy is known to be the queue's: a leader found
// that, or this machine wrote its newest pages when it ran the queue.
func (n *Node) vouched() bool {
	if n.same.Load() {
		return true
	} else if n.bad.Load() {
		return false
	}
	term, err := n.logs.GetUint64(servedKey)
	n.file.mu.Lock()
	defer n.file.mu.Unlock()
	return err == nil && term != 0 && n.file.last <= term
}

const spareRoom = 256 << 20 // for the first of the running queue's WAL

// serveWithin is how long a leader may go without getting on before it serves.
// Each time this machine fails at it, it gets twice as long the next time, so a
// slow one gets there in the end.
const serveWithin = 30 * time.Second

// leadProgress belongs to one lead. Keep the monotonic part of time.Now.
type leadProgress struct {
	step    atomic.Pointer[time.Time]
	flushed atomic.Pointer[time.Time] // stays valid for one stall window, even after a copy finishes
}

func (p *leadProgress) gotOn() {
	now := time.Now()
	p.step.Store(&now)
}

func (p *leadProgress) synced() {
	now := time.Now()
	p.step.Store(&now)
	p.flushed.Store(&now)
}

// Serving says that this machine answers as the queue now.
func (n *Node) Serving() {
	n.mu.Lock()
	defer n.mu.Unlock()
	select {
	case <-n.serving:
		return
	default:
		close(n.serving)
	}
	if err := os.Remove(triesPath(n.cfg.Queue)); err != nil && !errors.Is(err, os.ErrNotExist) {
		log.Printf("standby: %v", err)
	}
}

// watchStart ends a leader that doesn't come to serve, whatever holds it up: a
// share, a port in use, a missing key. Others hear it and would wait for ever.
func (n *Node) watchStart(within time.Duration, over <-chan struct{}, progress *leadProgress) {
	for t := time.NewTicker(time.Second); ; {
		select {
		case <-over:
		case <-n.serving:
		case <-n.failed:
		case <-t.C:
			if time.Since(*progress.step.Load()) < within || n.alone() {
				continue
			}
			log.Printf("standby: this machine leads and doesn't serve the queue; another one takes over")
			os.Exit(1)
		}
		t.Stop()
		return
	}
}

// begin is the start of a run as the leader, until over is closed.
func (n *Node) begin(over <-chan struct{}, progress *leadProgress) {
	progress.gotOn()
	go n.watchDisk(over, progress)
	n.before = n.cfg.tries()
	go n.watchStart(serveWithin<<min(n.before.Failed, 6), over, progress)
	n.tried(tries{Failed: n.before.Failed + 1, At: time.Now()})
}

func (n *Node) tried(t tries) {
	raw, err := json.Marshal(t)
	if err == nil {
		err = localfs.WriteDurable(triesPath(n.cfg.Queue), raw)
	}
	if err != nil {
		log.Printf("standby: %v", err)
	}
}

// lead waits until this machine leads, its copy holds everything the majority
// kept, and it lacks nothing. When it loses the lead or hands it on before
// that, it stands by again. The process goes on, since the next leader needs
// its vote, and it may be the only one that still has the key to the copies.
func (n *Node) lead(ctx context.Context, serves bool) error {
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-n.failed:
			return n.Err()
		case leads := <-n.Raft.LeaderCh():
			if !leads {
				continue
			}
		}
		over := make(chan struct{})
		var progress leadProgress
		if serves {
			n.begin(over, &progress)
		}
		stays, err := n.stays(ctx, serves, &progress)
		if stays {
			return err
		}
		close(over)
		if err != nil {
			return err
		}
		if serves { // that was no failure
			n.tried(n.before)
		}
		n.mu.Lock()
		n.hold = false
		n.mu.Unlock()
	}
}

// stays reports whether this machine goes on as the leader.
func (n *Node) stays(ctx context.Context, serves bool, progress *leadProgress) (bool, error) {
	term := n.Raft.CurrentTerm()
	leads := func() bool { return n.Raft.State() == raft.Leader && n.Raft.CurrentTerm() == term }
	if err := n.Raft.Barrier(0).Error(); errors.Is(err, raft.ErrRaftShutdown) || err != nil && leads() {
		return false, err
	}
	rests := serves && n.before.rests() && !n.before.Passed
	// If every machine just started, the one whose disk was put back could win.
	// The one that ran the queue last has the copy that the others' must be like.
	unknown := !n.passed && !n.vouched()
	if (rests || unknown) && !n.alone() && leads() && n.Move("") == nil {
		n.before.Passed, n.passed = n.before.Passed || rests, true
		return false, nil
	}
	for {
		progress.gotOn()
		waits, err := n.takes(serves, progress)
		if corrupt := errors.Is(err, store.ErrCorrupt); corrupt && !n.alone() {
			n.spoil(err)
			waits = true
		} else if corrupt {
			err = damaged(err)
		}
		if !leads() {
			return false, nil
		}
		if err == nil {
			break
		}
		if !waits {
			return false, err
		}
		if n.lacks != err.Error() {
			n.lacks = err.Error()
			log.Printf("queue: this computer leads but can't run the queue, so another one takes it as soon as one can: %v", err)
		}
		// Any of them may have what is missing. If none does, the lead mustn't go
		// round without a pause.
		if time.Since(n.gave) > ReportEvery && n.Move("") == nil {
			n.gave = time.Now()
			return false, nil
		}
		select {
		case <-ctx.Done():
			return false, ctx.Err()
		case <-n.failed:
			return false, n.Err()
		case <-time.After(ReportEvery):
		}
	}
	if serves {
		if err := n.logs.SetUint64(servedKey, term); err != nil {
			return false, err
		}
	}
	if !leads() {
		return false, nil
	}
	n.file.lead(term)
	return true, nil
}

// takes makes what this leader works on, or only proves its copy. It reports
// whether an error is one that another machine may not have.
func (n *Node) takes(serves bool, progress *leadProgress) (waits bool, err error) {
	if err := n.file.missing(); err != nil {
		return false, err
	}
	if n.bad.Load() && !n.alone() {
		return true, errors.New("its copy of the queue isn't the right one")
	}
	if n.cfg.Lacks != nil {
		if err := n.cfg.Lacks(n.File()); err != nil {
			return true, err
		}
	}
	if !serves {
		return false, n.file.copyTo(io.Discard, func(time.Time, int) error { progress.gotOn(); return nil })
	}
	n.run.File, n.run.Made, err = n.file.run(progress.gotOn, progress.synced)
	return false, err
}

// Lead waits until this machine may run the queue, and makes the database that
// the queue then works on. It returns store.ErrCorrupt if the copy here is not
// what the log left.
func (n *Node) Lead(ctx context.Context) (*store.Shipping, error) {
	if err := n.lead(ctx, true); err != nil {
		return nil, err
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
	return &store.Shipping{File: n.run.File, Made: n.run.Made, Begin: n.commit, Settle: n.Settle}, nil
}

// commit runs under the queue's lock before each commit, which is then handed
// over. A thousand may wait for the log before the queue does.
func (n *Node) commit() (func(store.Pages, error) error, error) {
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
			for raw := range encode(p) { // none for a commit without pages
				c = append(c, n.Raft.Apply(raw, 0))
			}
			n.mu.Lock()
			if len(c) > 0 {
				n.traffic.Commits++
			}
			n.traffic.Bytes += uint64(len(p.Data))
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
	leads := n.ask()
	if err := n.Settle()(); err != nil {
		return err
	}
	return leads()
}

// asks are the questions to the other voters whether this machine still leads.
// Raft's own VerifyLeader won't do. It counts members without a vote, and takes an
// answer to an earlier question, which can be as old as this process was frozen.
type asks struct {
	term uint64
	last uint64                    // the newest question
	of   map[raft.ServerID]*asking // a voter
}

type asking struct {
	busy bool
	yes  uint64 // the newest question it agreed to
}

// ask returns a wait until a majority agreed after the call. Many calls share a
// question.
func (n *Node) ask() func() error {
	term := n.Raft.CurrentTerm()
	n.mu.Lock()
	defer n.mu.Unlock()
	if !n.leads(term) { // before it touches the questions of a newer term
		return func() error { return raft.ErrNotLeader }
	}
	a := &n.asks
	if a.term != term {
		*a = asks{term: term, last: a.last, of: map[raft.ServerID]*asking{}}
	}
	a.last++
	this := a.last
	n.agreed(this, term) // only to ask
	return func() error {
		n.mu.Lock()
		defer n.mu.Unlock()
		for n.err == nil {
			if done, err := n.agreed(this, term); done || err != nil {
				return err
			}
			n.moved.Wait()
		}
		return n.err
	}
}

// agreed reports whether a majority of those who have a vote now agreed to this
// question, and asks who hasn't. n.mu is held.
func (n *Node) agreed(this, term uint64) (bool, error) {
	servers := n.Servers()
	if !n.leads(term) { // or these are the members of another leader, who may be in this term
		return false, raft.ErrNotLeader
	}
	votes := 0
	for _, s := range servers {
		if s.Suffrage != raft.Voter {
			continue
		} else if s.ID == n.ID() {
			votes++
			continue
		}
		v := n.asks.of[s.ID]
		if v == nil {
			v = &asking{}
			n.asks.of[s.ID] = v
		}
		if v.yes >= this {
			votes++
		} else if !v.busy {
			v.busy = true
			go n.askOne(s, v, term)
		}
	}
	return votes > voters(servers)/2, nil
}

func (n *Node) leads(term uint64) bool {
	return n.Raft.State() == raft.Leader && n.Raft.CurrentTerm() == term // the order matters
}

// askOne asks a voter until it agreed to the newest question, has no vote any more,
// or this machine no longer leads. It is raft's own heartbeat.
func (n *Node) askOne(s raft.Server, v *asking, term uint64) {
	me := n.trans.EncodePeer(n.ID(), n.trans.LocalAddr())
	beat := raft.AppendEntriesRequest{RPCHeader: raft.RPCHeader{ProtocolVersion: raft.ProtocolVersionMax, ID: []byte(n.ID()), Addr: me}, Term: term, Leader: me}
	pause := 20 * time.Millisecond
	n.mu.Lock()
	defer n.mu.Unlock()
	for on := true; on && n.err == nil && n.asks.term == term && v.yes < n.asks.last; {
		this := n.asks.last
		n.mu.Unlock()
		var said raft.AppendEntriesResponse
		err := n.trans.AppendEntries(s.ID, s.Address, &beat, &said)
		yes := err == nil && said.Success
		if !yes {
			time.Sleep(pause)
			pause = min(2*pause, time.Second)
			now := n.Servers() // it may have moved, or left
			i := slices.IndexFunc(now, func(o raft.Server) bool { return o.ID == s.ID && o.Suffrage == raft.Voter })
			if on = i >= 0; on {
				s = now[i]
			}
		}
		on = on && n.leads(term)
		n.mu.Lock()
		if yes {
			v.yes = this
		}
		n.moved.Broadcast() // also without a yes: who has a vote may have changed
	}
	v.busy = false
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
			n.spoil(err)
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
		b := n.logs.base
		b.mu.Lock()
		held := b.holding()
		b.mu.Unlock()
		if !held && n.file.due() {
			if err := n.Raft.Snapshot().Error(); err != nil && !errors.Is(err, raft.ErrNothingNewToSnapshot) {
				log.Printf("standby: %v", err)
			}
		}
	}
}

// Servers are the group's members, as the log last had them.
func (n *Node) Servers() []raft.Server {
	f := n.Raft.GetConfiguration()
	if f.Error() != nil {
		return nil
	}
	return slices.Clone(f.Configuration().Servers) // raft goes on using its own
}

func (n *Node) addressOf(id raft.ServerID) raft.ServerAddress {
	for _, s := range n.Servers() {
		if s.ID == id {
			return s.Address
		}
	}
	return ""
}

func voters(all []raft.Server) (n int) {
	for _, s := range all {
		if s.Suffrage == raft.Voter {
			n++
		}
	}
	return n
}

// alone reports whether nobody else could take over.
func (n *Node) alone() bool { return voters(n.Servers()) < 2 }

type diskProbe struct {
	done chan struct{}
	err  error
}

// tryDisk shares an in-flight probe across leads. A successor can use its
// result, but the start of an older probe never changes the successor's timer.
func (n *Node) tryDisk(path string) *diskProbe {
	n.probing.Lock()
	defer n.probing.Unlock()
	if n.pendingProbe != nil {
		return n.pendingProbe
	}
	p := &diskProbe{done: make(chan struct{})}
	n.pendingProbe = p
	go func() {
		p.err = n.probe(path)
		n.probing.Lock()
		n.pendingProbe = nil
		close(p.done)
		n.probing.Unlock()
	}()
	return p
}

// watchDisk ends a leader whose disk stops completing probes or advancing the
// working copy. A hung leader would still be heard, so nobody would take over.
// The process exits at once because closing would wait for the same disk.
func (n *Node) watchDisk(over <-chan struct{}, progress *leadProgress) {
	path := filepath.Join(n.cfg.Queue.Dir(), "probe")
	for {
		select {
		case <-over:
			return
		case <-n.failed:
			return
		default:
		}
		p := n.tryDisk(path)
		stalled := time.NewTimer(n.cfg.Stall)
		deadline := stalled.C
	wait:
		select {
		case <-over:
			stalled.Stop()
			return
		case <-n.failed:
			stalled.Stop()
			return
		case <-p.done:
			stalled.Stop()
		case <-deadline:
			if last := progress.flushed.Load(); last != nil {
				if left := n.cfg.Stall - time.Since(*last); left > 0 {
					stalled.Reset(left)
					goto wait
				}
			}
			select {
			case <-over:
				return
			case <-n.failed:
				return
			case <-p.done:
			default:
				if !n.alone() {
					log.Printf("standby: the queue's disk took no write in %s; another machine takes over", n.cfg.Stall)
					os.Exit(1)
				}
				deadline = nil // waiting is all there is
				goto wait
			}
		}
		if p.err != nil && !n.alone() {
			select {
			case <-over:
			case <-n.failed:
			default:
				n.fail(fmt.Errorf("the queue's disk takes no writes: %w", p.err))
			}
			return
		}
		select {
		case <-over:
			return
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

// Move hands the queue to another member, any that votes if to is empty. New
// decisions wait meanwhile. The caller then exits. One that doesn't answer isn't
// tried: raft could wait for it much longer than it says, and take no decision
// while it does.
func (n *Node) Move(to raft.ServerID) error {
	all := n.Servers()
	at := slices.IndexFunc(all, func(s raft.Server) bool { return s.ID == to })
	if to == "" {
		mrand.Shuffle(len(all), func(i, j int) { all[i], all[j] = all[j], all[i] })
		at = slices.IndexFunc(all, func(s raft.Server) bool {
			return s.ID != n.ID() && s.Suffrage == raft.Voter && n.answers(s.Address)
		})
	} else if at >= 0 && !n.answers(all[at].Address) {
		at = -1
	}
	if at < 0 {
		return errors.New("standby: no other machine answers")
	}
	n.mu.Lock()
	n.hold = true
	n.mu.Unlock()
	err := n.Settle()()
	if err == nil {
		err = n.Raft.LeadershipTransferToServer(all[at].ID, all[at].Address).Error()
	}
	if err != nil {
		n.mu.Lock()
		n.hold = false
		n.moved.Broadcast()
		n.mu.Unlock()
	}
	return err
}

// ID names this member.
func (n *Node) ID() raft.ServerID { return raft.ServerID(n.cfg.ID) }

// Alone reports whether nobody else could take over.
func (n *Node) Alone() bool { return n.alone() }

// Leave ends the member. The caller keeps the claim.
func (n *Node) Leave() error {
	_, err := n.end()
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
	go func() {
		// Raft does not join transport heartbeats, which can write the term.
		// Closing failed prevents new callbacks from reaching Raft.
		n.beatMu.Lock()
		n.beatMu.Unlock()
		n.beats.Wait()
		err := n.Raft.Shutdown().Error()
		n.disk.Wait()
		ended <- err
	}()
	select {
	case err := <-ended:
		return true, errors.Join(err, n.logs.Close(), n.file.close())
	case <-time.After(time.Second):
		// Raft or disk work is still stuck. Keep the claim until the
		// process exits, as in a power cut.
		return false, errors.New("standby: shutdown did not finish")
	}
}

var errCopies = errors.New("standby: other machines hold this queue too, and they can't be reached to end that")

// Alone reports whether no other machine holds this one's queue, so that End can
// do without them.
func Alone(c Config) (bool, error) {
	servers, _, err := Known(c)
	return len(servers) == 1, err
}

// End ends the log of a queue that only this machine holds. It returns the
// copy, which has everything the log held, for store.Claim.Plain.
func End(ctx context.Context, c Config) (file string, err error) {
	if alone, err := Alone(c); err != nil {
		return "", err
	} else if !alone {
		return "", errCopies
	}
	c.Listen, c.Silence = "", 200*time.Millisecond
	n, err := Start(c)
	if err != nil {
		return "", err
	}
	if err := n.Leads(ctx); err != nil {
		return "", errors.Join(err, n.Leave())
	}
	return n.End()
}

// Leads waits until this machine leads, to End the log.
func (n *Node) Leads(ctx context.Context) error { return n.lead(ctx, false) }

// File is this machine's copy.
func (n *Node) File() string { n.file.mu.Lock(); defer n.file.mu.Unlock(); return n.file.f.Name() }

// End has the other members leave the group that this machine leads, and ends
// the log here. Each step leaves a majority that answers, so the dead go first.
func (n *Node) End() (file string, err error) {
	for err == nil {
		servers := n.Servers()
		if n.Raft.State() != raft.Leader || len(servers) == 0 {
			err = errors.New("another machine runs the queue")
			break
		}
		if len(servers) == 1 {
			break
		}
		here := map[raft.ServerID]bool{n.ID(): true}
		for _, s := range servers {
			here[s.ID] = here[s.ID] || n.answers(s.Address)
		}
		next := raft.ServerID("")
		for _, s := range servers {
			votes, alive := 0, 0
			for _, o := range servers {
				if o.ID != s.ID && o.Suffrage == raft.Voter {
					votes++
					if here[o.ID] {
						alive++
					}
				}
			}
			if s.ID != n.ID() && 2*alive > votes && (next == "" || !here[s.ID]) {
				next = s.ID
			}
		}
		if next == "" {
			time.Sleep(100 * time.Millisecond) // one is slow to answer, or this one no longer leads
			continue
		}
		err = n.Raft.RemoveServer(next, 0, changeWait).Error()
	}
	if err == nil {
		err = n.file.copyTo(io.Discard, nil)
	}
	file = n.File()
	return file, errors.Join(err, n.Leave())
}

func (n *Node) answers(at raft.ServerAddress) bool {
	dial := func() (net.Conn, error) { return net.DialTimeout("tcp", string(at), 2*time.Second) }
	if n.link != nil {
		dial = func() (net.Conn, error) { return n.link.Dial(at, 2*time.Second) }
	}
	c, err := dial()
	if err == nil {
		c.Close()
	}
	return err == nil
}
