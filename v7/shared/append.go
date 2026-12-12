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
const (
	maxAppendFrame = 1 << 20
	maxChunkBytes  = 4 << 20
	// A 1 MiB lock appears in both the extension and recipe, then in
	// the change history, with two layers of base64. Bound the entire
	// encoded append separately and reserve the widest Raft headers.
	maxDecisionBytes  = 16 << 20
	appendHeaderBytes = 128
)

var ErrDecisionTooLarge = errors.New("shared: decision exceeds the encoded append limit")

// Term zero never enters Raft. For a fragmented append, Index is the byte
// offset, Commit the total length and Context the complete message digest.
// For a multi-chunk append the first frame of each fixed-size chunk also
// carries that chunk's digest. No frame straddles a chunk boundary.
// Recovery probes use the same framing with total zero.
func (n *Node) appendFrame(to uint64, token []byte, offset, total int, data []byte) pb.Message {
	if total > maxChunkBytes {
		remaining := maxChunkBytes - offset%maxChunkBytes
		if offset+remaining < total {
			data = data[:min(remaining, len(data))]
		}
		if offset%maxChunkBytes == 0 {
			sum := sha256.Sum256(data)
			token = append(token, sum[:]...)
		}
	}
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
	from, total         uint64
	sum, chunkSum, data []byte
	until               time.Time
}

func (n *Node) expirePartial(now time.Time) {
	if n.partial != nil && !now.Before(n.partial.until) {
		n.partial = nil
	}
}

func (n *Node) receivePart(m pb.Message) error {
	if m.Commit > maxDecisionBytes {
		return ErrDecisionTooLarge
	}
	startChunk := m.Commit > maxChunkBytes && m.Index%maxChunkBytes == 0
	contextSize := sha256.Size
	if startChunk {
		contextSize += sha256.Size
	}
	if m.Commit <= maxAppendFrame || len(m.Context) != contextSize || len(m.Entries) != 1 ||
		len(m.Entries[0].Data) == 0 || m.Size() > maxAppendFrame {
		return errors.New("shared: invalid append frame")
	}
	digest := m.Context[:sha256.Size]
	now := n.cfg.Clock.Now()
	n.expirePartial(now)
	p := n.partial
	if p == nil || p.from != m.From || p.total != m.Commit || !bytes.Equal(p.sum, digest) {
		if m.Index != 0 {
			return nil
		}
		p = &partialAppend{from: m.From, total: m.Commit, sum: digest,
			data: make([]byte, 0, m.Commit), until: now.Add(n.cfg.CommitTimeout)}
		n.partial = p
	}
	if uint64(len(p.data)) != m.Index {
		// A duplicate first frame cannot renew the original deadline.
		return nil
	}
	part := m.Entries[0].Data
	chunkStart := len(p.data) / maxChunkBytes * maxChunkBytes
	chunkEnd := min(chunkStart+maxChunkBytes, cap(p.data))
	if len(part) > chunkEnd-len(p.data) {
		n.partial = nil
		return ErrDecisionTooLarge
	}
	if startChunk {
		p.chunkSum = m.Context[sha256.Size:]
	}
	p.data = append(p.data, part...)
	if len(p.data) == chunkEnd && p.chunkSum != nil {
		sum := sha256.Sum256(p.data[chunkStart:])
		if !bytes.Equal(sum[:], p.chunkSum) {
			n.partial = nil
			return errors.New("shared: corrupt append chunk")
		}
	}
	if uint64(len(p.data)) < p.total {
		return nil
	}
	n.partial = nil
	sum := sha256.Sum256(p.data)
	if !bytes.Equal(sum[:], p.sum) {
		return errors.New("shared: corrupt append")
	}
	var msg pb.Message
	if err := msg.Unmarshal(p.data); err != nil {
		return err
	}
	if msg.From != p.from || msg.To != n.cfg.Member || msg.Type != pb.MsgApp || msg.Term == 0 {
		return errors.New("shared: invalid reassembled append")
	}
	for _, entry := range msg.Entries {
		if len(entry.Data) > maxDecisionBytes-appendHeaderBytes {
			return ErrDecisionTooLarge
		}
	}
	return n.raw.Step(msg)
}
