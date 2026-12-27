package standby

import (
	"io"
	"slices"
	"sync"

	"github.com/hashicorp/raft"

	"mycelium/v7/localfs"
)

// A live copy needs the log from the starting point it was opened at.
// Raft closes it after InstallSnapshot returns, including on network failure.
// Keep the starting point through installation, then until the peer has
// acknowledged the tail. Heartbeats alone say nothing about that progress.
type transfer struct {
	io.Reader
	stream io.Closer
	once   sync.Once
	b      *baseStore
}

func (s *transfer) Close() error {
	err := s.stream.Close()
	s.once.Do(func() {
		s.b.mu.Lock()
		s.b.open--
		s.b.mu.Unlock()
	})
	return err
}

func (t transport) InstallSnapshot(id raft.ServerID, at raft.ServerAddress, req *raft.InstallSnapshotRequest, resp *raft.InstallSnapshotResponse, data io.Reader) error {
	err := t.NetworkTransport.InstallSnapshot(id, at, req, resp, data)
	if err == nil && resp.Success {
		b := t.n.logs.base
		b.mu.Lock()
		if b.catching == nil {
			b.catching = make(map[raft.ServerID]uint64)
		}
		b.catching[id] = req.Term
		b.mu.Unlock()
	}
	return err
}

func (t transport) AppendEntries(id raft.ServerID, at raft.ServerAddress, req *raft.AppendEntriesRequest, resp *raft.AppendEntriesResponse) error {
	err := t.NetworkTransport.AppendEntries(id, at, req, resp)
	if err == nil {
		t.n.noteAddress(id, resp.RPCHeader)
	}
	if req.PrevLogEntry == 0 && len(req.Entries) == 0 {
		return err
	}
	b := t.n.logs.base
	b.mu.Lock()
	defer b.mu.Unlock()
	if term, ok := b.catching[id]; ok && term == req.Term {
		through := req.PrevLogEntry + uint64(len(req.Entries))
		if err != nil || !resp.Success || through+t.n.cfg.Trailing > t.n.logs.part.Load().LastIndex() {
			delete(b.catching, id)
		}
	}
	return err
}

// Raft switches to its pipeline after the first batch, even when the log
// grew during that batch. Keep seeing acknowledgements until caught up.
func (t transport) AppendEntriesPipeline(id raft.ServerID, at raft.ServerAddress) (raft.AppendPipeline, error) {
	b := t.n.logs.base
	b.mu.Lock()
	_, pending := b.catching[id]
	b.mu.Unlock()
	if pending {
		return nil, raft.ErrPipelineReplicationNotSupported
	}
	return t.NetworkTransport.AppendEntriesPipeline(id, at)
}

// holding runs under b.mu, both before a local snapshot and at publication
// in case a transfer began in between. A lost leader or removed member no
// longer gets append replies. Leave the same space for log and growth that
// the queue requires when choosing a new member.
func (b *baseStore) holding() bool {
	if b.open == 0 && len(b.catching) == 0 {
		return false
	}
	r := b.log.part.Load()
	if r == nil || r.State() != raft.Leader {
		clear(b.catching)
		return false
	}
	if len(b.catching) > 0 {
		servers := r.GetConfiguration().Configuration().Servers
		for id, term := range b.catching {
			if !slices.ContainsFunc(servers, func(s raft.Server) bool { return s.ID == id }) || term != r.CurrentTerm() {
				delete(b.catching, id)
			}
		}
	}
	return (b.open > 0 || len(b.catching) > 0) && roomToGrow(b.queue.Dir(), 0)
}

// Keep the disk floor and the log reserve from dev.newMembers.
func roomToGrow(dir string, extra uint64) bool {
	free, total, err := localfs.Usage(dir)
	return err == nil && free > localfs.DiskFloor(total)+(2<<30)+extra
}
