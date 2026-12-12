package shared

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"time"

	pb "go.etcd.io/raft/v3/raftpb"
)

// Raft's MaxSizePerMsg limits the sum of entry sizes, excludes headers
// and always permits the first entry. Bound the actual serialized frames
// so a recovery probe can exercise the largest send, even for a large job.
const maxAppendFrame = 1 << 20

// Term zero never enters Raft. For a fragmented append, Index is the byte
// offset, Commit the total length and Context the complete message digest.
// Recovery probes use the same framing with total zero.
func (n *Node) appendFrame(to uint64, token []byte, offset, total int, data []byte) pb.Message {
	part := data[:min(len(data), maxAppendFrame)]
	m := pb.Message{
		Type: pb.MsgApp, From: n.cfg.Member, To: to, Context: token,
		Index: uint64(offset), Commit: uint64(total), Entries: []pb.Entry{{Data: part}},
	}
	if excess := m.Size() - maxAppendFrame; excess > 0 {
		m.Entries[0].Data = part[:len(part)-excess]
	}
	return m
}

func (n *Node) sendParts(to uint64, data []byte) error {
	sum := sha256.Sum256(data)
	for offset := 0; offset < len(data); {
		if n.progress.stopped() {
			return ErrWithdrawn
		}
		part := n.appendFrame(to, sum[:], offset, len(data), data[offset:])
		if err := n.send(part); err != nil {
			return err
		}
		offset += len(part.Entries[0].Data)
	}
	return nil
}

// Retain at most one incomplete append, bounded by the commit deadline.
// Treat a gap, reorder or competing transfer as packet loss. Raft retries
// the original message. Never acknowledge or step a partial append.
type partialAppend struct {
	from, total uint64
	sum, data   []byte
	until       time.Time
}

func (n *Node) receivePart(m pb.Message) error {
	if m.Commit <= maxAppendFrame || len(m.Context) != sha256.Size || len(m.Entries) != 1 ||
		len(m.Entries[0].Data) == 0 || m.Size() > maxAppendFrame {
		return errors.New("shared: invalid append frame")
	}
	now := n.cfg.Clock.Now()
	if m.Index == 0 {
		n.partial = &partialAppend{from: m.From, total: m.Commit, sum: m.Context, until: now.Add(n.cfg.CommitTimeout)}
	}
	p := n.partial
	if p == nil || p.from != m.From || p.total != m.Commit || !bytes.Equal(p.sum, m.Context) ||
		uint64(len(p.data)) != m.Index || !now.Before(p.until) {
		return nil
	}
	p.data = append(p.data, m.Entries[0].Data...)
	if uint64(len(p.data)) < p.total {
		return nil
	}
	n.partial = nil
	sum := sha256.Sum256(p.data)
	if uint64(len(p.data)) != p.total || !bytes.Equal(sum[:], p.sum) {
		return errors.New("shared: corrupt append")
	}
	var msg pb.Message
	if err := msg.Unmarshal(p.data); err != nil {
		return err
	}
	if msg.From != p.from || msg.To != n.cfg.Member || msg.Type != pb.MsgApp || msg.Term == 0 {
		return errors.New("shared: invalid reassembled append")
	}
	return n.raw.Step(msg)
}
