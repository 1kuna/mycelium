package standby

import (
	"io"
	"slices"
	"sync/atomic"
	"time"

	"github.com/hashicorp/raft"

	"mycelium/v7/localfs"
)

const catchupIdle = 30 * time.Second

// The starting point's lock protects the holds and their acknowledged indexes.
type catchup struct {
	term  uint64
	holds map[catchupPeer]*catchupHold
}

type catchupPeer struct {
	id raft.ServerID
	at raft.ServerAddress
}

func (p catchupPeer) matches(s raft.Server) bool {
	return s.ID == p.id && s.Address == p.at
}

type catchupHold struct {
	started  time.Time
	progress atomic.Int64 // elapsed since started, also read by the snapshot stream
	through  uint64
	sending  bool
}

func (h *catchupHold) idle() bool {
	return time.Since(h.started)-time.Duration(h.progress.Load()) >= catchupIdle
}

func (h *catchupHold) advanced() { h.progress.Store(int64(time.Since(h.started))) }

type catchupReader struct {
	io.Reader
	hold *catchupHold
}

func (s catchupReader) Read(p []byte) (int, error) {
	n, err := s.Reader.Read(p)
	if n > 0 {
		s.hold.advanced()
	}
	return n, err
}

// holding runs before scheduling a snapshot and again when it publishes.
func (b *baseStore) holding() bool {
	c := &b.catchup
	if len(c.holds) == 0 {
		return false
	}
	r := b.log.part.Load()
	if r.State() != raft.Leader || r.CurrentTerm() != c.term || !b.room() {
		*c = catchup{}
		return false
	}
	members := r.GetConfiguration().Configuration().Servers
	for peer, hold := range c.holds {
		if hold.idle() || !slices.ContainsFunc(members, peer.matches) {
			delete(c.holds, peer)
		}
	}
	return len(c.holds) > 0
}

// retain starts at the transport, where Raft supplies the destination. Check
// the starting point again in case it moved between Open and this RPC.
func (b *baseStore) retain(peer catchupPeer, req *raft.InstallSnapshotRequest, generation uint64) *catchupHold {
	b.mu.Lock()
	defer b.mu.Unlock()
	held := b.holding()
	r := b.log.part.Load()
	if r == nil || r.State() != raft.Leader || r.CurrentTerm() != req.Term || b.generation != generation {
		return nil
	}
	members := r.GetConfiguration().Configuration().Servers
	if !slices.ContainsFunc(members, peer.matches) {
		return nil
	}
	if !held {
		if !b.room() {
			return nil
		}
		b.catchup = catchup{term: req.Term, holds: make(map[catchupPeer]*catchupHold)}
	}
	h := &catchupHold{started: time.Now(), through: req.LastLogIndex, sending: true}
	b.catchup.holds[peer] = h
	return h
}

func (t transport) InstallSnapshot(id raft.ServerID, at raft.ServerAddress, req *raft.InstallSnapshotRequest, resp *raft.InstallSnapshotResponse, data io.Reader) error {
	stream, ok := data.(snapshotStream)
	if !ok {
		return t.NetworkTransport.InstallSnapshot(id, at, req, resp, data)
	}
	b := t.n.logs.base
	peer := catchupPeer{id, at}
	h := b.retain(peer, req, stream.generation)
	if h == nil {
		return t.NetworkTransport.InstallSnapshot(id, at, req, resp, data)
	}
	err := t.NetworkTransport.InstallSnapshot(id, at, req, resp, catchupReader{data, h})
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.holding() && b.catchup.holds[peer] == h {
		if err != nil || !resp.Success || resp.Term > req.Term {
			delete(b.catchup.holds, peer)
		} else {
			h.sending = false
			h.advanced()
		}
	}
	return err
}

func (t transport) AppendEntries(id raft.ServerID, at raft.ServerAddress, req *raft.AppendEntriesRequest, resp *raft.AppendEntriesResponse) error {
	err := t.NetworkTransport.AppendEntries(id, at, req, resp)
	if req.PrevLogEntry == 0 && len(req.Entries) == 0 {
		return err // a heartbeat acknowledges no log entries
	}
	b := t.n.logs.base
	peer := catchupPeer{id, at}
	b.mu.Lock()
	defer b.mu.Unlock()
	if h := b.catchup.holds[peer]; h != nil && !h.sending && b.catchup.term == req.Term {
		through := req.PrevLogEntry + uint64(len(req.Entries))
		// Leave room for writes arriving as the peer switches to pipelining.
		if err != nil || !resp.Success || resp.Term > req.Term || h.idle() ||
			through+t.n.cfg.Trailing/2 >= t.n.Raft.LastIndex() {
			delete(b.catchup.holds, peer)
		} else if through > h.through {
			h.through = through
			h.advanced()
		}
	}
	return err
}

// Raft may start pipelining after the first batch. Keep observing replies
// until that peer has acknowledged enough of the tail.
func (t transport) AppendEntriesPipeline(id raft.ServerID, at raft.ServerAddress) (raft.AppendPipeline, error) {
	b := t.n.logs.base
	b.mu.Lock()
	h := b.catchup.holds[catchupPeer{id, at}]
	pending := h != nil && !h.idle()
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
