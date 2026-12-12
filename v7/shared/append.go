package shared

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/store"

	pb "go.etcd.io/raft/v3/raftpb"
)

// Raft's MaxSizePerMsg limits the sum of entry sizes, excludes headers
// and always permits the first entry. Bound the actual serialized frames
// so a recovery probe can exercise the largest send, even for a large job.
const (
	maxAppendFrame = 1 << 20
	maxChunkBytes  = 4 << 20
	// One 64 MiB HTTP envelope for distinct input bytes, plus one for
	// generated row data, history references and the receipt. Targets
	// share files by digest. Reserve the widest Raft headers inside it.
	maxDecisionBytes  = 2 * contract.MaxRequestBody
	appendHeaderBytes = 128

	// MaxDecisionFrames is the per-peer queue space for one complete send.
	// Each 4 MiB chunk takes four full frames and a short header spill.
	MaxDecisionFrames = (maxDecisionBytes / maxChunkBytes) * (maxChunkBytes/maxAppendFrame + 1)
)

var ErrDecisionTooLarge = store.ErrDecisionTooLarge

// Term zero never enters Raft. For a fragmented append, Index is the byte
// offset and Commit the total length. Context starts with the SHA-256 of
// header and data. Frame zero carries the detached header, if any. Each
// chunk of a multi-chunk append adds its own digest at the end of its first
// frame's Context. No frame straddles a chunk boundary.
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

func appendDigest(header, data []byte) []byte {
	h := sha256.New()
	h.Write(header)
	h.Write(data)
	return h.Sum(nil)
}

func (n *Node) sendParts(to uint64, header, data []byte) error {
	sum := appendDigest(header, data)
	for offset := 0; offset < len(data); {
		if n.progress.stopped() {
			return ErrWithdrawn
		}
		token := sum
		if offset == 0 {
			token = append(token, header...)
		}
		part := n.appendFrame(to, token, offset, len(data), data[offset:])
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
	header              []byte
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
	headerSize := len(m.Context) - contextSize
	if m.Commit <= maxAppendFrame || headerSize < 0 || headerSize > appendHeaderBytes ||
		headerSize != 0 && m.Index != 0 || len(m.Entries) != 1 ||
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
		p = &partialAppend{from: m.From, total: m.Commit, sum: digest, header: m.Context[sha256.Size : sha256.Size+headerSize],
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
		p.chunkSum = m.Context[sha256.Size+headerSize:]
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
	if !bytes.Equal(appendDigest(p.header, p.data), p.sum) {
		return errors.New("shared: corrupt append")
	}
	var msg pb.Message
	if len(p.header) == 0 {
		if len(p.data) > maxChunkBytes {
			return ErrDecisionTooLarge
		}
		if err := msg.Unmarshal(p.data); err != nil {
			return err
		}
	} else {
		if err := msg.Unmarshal(p.header); err != nil || len(msg.Entries) != 1 || len(msg.Entries[0].Data) != 0 {
			return errors.New("shared: invalid append header")
		}
		msg.Entries[0].Data = p.data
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
