package standby

import (
	"io"
	"slices"

	"github.com/hashicorp/raft"

	"mycelium/v7/localfs"
)

// catchup holds a starting point and the log after it while a member takes
// the full file and then its tail. The starting point's lock protects it.
type catchup struct {
	term    uint64
	members []raft.Server
	sending map[*transfer]struct{}
	waiting map[raft.ServerID]struct{}
}

type transfer struct {
	io.Reader
	stream io.Closer
	base   *baseStore
}

func (s *transfer) Close() error {
	err := s.stream.Close()
	s.base.mu.Lock()
	delete(s.base.catchup.sending, s)
	s.base.mu.Unlock()
	return err
}

// retain runs with b.mu held, so compaction cannot move the starting point
// between opening the file and protecting the log.
func (b *baseStore) retain(s *transfer) {
	if b.log == nil {
		return
	}
	r := b.log.part.Load()
	if r == nil || r.State() != raft.Leader {
		return
	}
	if !b.holding() {
		if !b.room() {
			return
		}
		b.catchup = catchup{term: r.CurrentTerm(), members: r.GetConfiguration().Configuration().Servers,
			sending: make(map[*transfer]struct{}), waiting: make(map[raft.ServerID]struct{})}
	}
	b.catchup.sending[s] = struct{}{}
}

// holding runs both before scheduling a snapshot and when it publishes.
// A new term or membership can leave a replication goroutine without another
// reply. Disk headroom takes precedence over finishing a transfer.
func (b *baseStore) holding() bool {
	c := &b.catchup
	if len(c.sending)+len(c.waiting) == 0 {
		return false
	}
	r := b.log.part.Load()
	if r.State() == raft.Leader && r.CurrentTerm() == c.term &&
		slices.Equal(r.GetConfiguration().Configuration().Servers, c.members) && b.room() {
		return true
	}
	*c = catchup{}
	return false
}

func (t transport) InstallSnapshot(id raft.ServerID, at raft.ServerAddress, req *raft.InstallSnapshotRequest, resp *raft.InstallSnapshotResponse, data io.Reader) error {
	err := t.NetworkTransport.InstallSnapshot(id, at, req, resp, data)
	s, ok := data.(*transfer)
	if err == nil && resp.Success && ok {
		b := s.base
		b.mu.Lock()
		if b.holding() && b.catchup.term == req.Term {
			if _, sending := b.catchup.sending[s]; sending {
				b.catchup.waiting[id] = struct{}{}
			}
		}
		b.mu.Unlock()
	}
	return err
}

func (t transport) AppendEntries(id raft.ServerID, at raft.ServerAddress, req *raft.AppendEntriesRequest, resp *raft.AppendEntriesResponse) error {
	err := t.NetworkTransport.AppendEntries(id, at, req, resp)
	if req.PrevLogEntry == 0 && len(req.Entries) == 0 {
		return err // a heartbeat acknowledges no log entries
	}
	b := t.n.logs.base
	b.mu.Lock()
	if _, ok := b.catchup.waiting[id]; ok && b.catchup.term == req.Term {
		through := req.PrevLogEntry + uint64(len(req.Entries))
		// Leave room for writes arriving as the peer switches to pipelining.
		if err != nil || !resp.Success || through+t.n.cfg.Trailing/2 >= t.n.Raft.LastIndex() {
			delete(b.catchup.waiting, id)
		}
	}
	b.mu.Unlock()
	return err
}

// Raft may start pipelining after the first batch. Keep observing replies
// until that peer has acknowledged enough of the tail.
func (t transport) AppendEntriesPipeline(id raft.ServerID, at raft.ServerAddress) (raft.AppendPipeline, error) {
	b := t.n.logs.base
	b.mu.Lock()
	_, pending := b.catchup.waiting[id]
	b.mu.Unlock()
	if pending {
		return nil, raft.ErrPipelineReplicationNotSupported
	}
	return t.NetworkTransport.AppendEntriesPipeline(id, at)
}

func logHasRoom(dir string) bool {
	free, total, err := localfs.Usage(dir)
	return err == nil && free > localfs.DiskFloor(total)+(2<<30)
}
