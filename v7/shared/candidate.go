package shared

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"io"
	"time"

	pb "go.etcd.io/raft/v3/raftpb"

	"mycelium/v7/internal/command"
	"mycelium/v7/internal/paged"
)

// Only the command executor can create a candidate. Receipt refers to
// the private generation until this exact entry is committed and applied.
type Candidate struct {
	Timing    DecisionTiming
	Facts     command.Facts
	Seal      paged.Seal
	Receipt   paged.Key
	Duplicate bool
	Result    json.RawMessage
}

// DecisionTiming is local evidence only. Cleanup is concurrent work that
// finished during the call. Agreement runs from local confirmation until
// application starts, including quorum and log persistence.
type DecisionTiming struct {
	Wait, Prepare, Agreement, Apply, Sync, Cleanup time.Duration
}

type CommandProgram struct {
	Data    *paged.Store
	Prepare func(context.Context, command.Input, *io.SectionReader, command.Facts) (Candidate, error)
	Replay  Replay
}

type stepObserver struct{}

type checkinSpillCapability struct{}

// RequireCheckinSpill checks all authenticated peers before a replicated
// leader can spill a new round. Standalone execution has no peer gate,
// and committed commands replay independently of the current connections.
func RequireCheckinSpill(ctx context.Context) error {
	if ready, ok := ctx.Value(checkinSpillCapability{}).(func() bool); ok && !ready() {
		return fmt.Errorf("%w: check-in spill requires all peers to support it", ErrUnavailable)
	}
	return nil
}

// StepCompleted reports a durable checkpoint. Peer traffic, retries and
// scheduling a new goroutine are not evidence of executor progress.
func StepCompleted(ctx context.Context) {
	if advance, ok := ctx.Value(stepObserver{}).(func()); ok {
		advance()
	}
}

// A local candidate follows the same framing and sync path as a received
// command. Keep the pin until durable append or rejection.
func (s *segments) stageLocal(ctx context.Context, member uint64, cluster, boot [16]byte, in command.Input, src *io.SectionReader, f command.Facts) (pb.Entry, *segmentPin, error) {
	raw, err := in.Descriptor(f)
	if err != nil {
		return pb.Entry{}, nil, err
	}
	entry := pb.Entry{Term: f.Term, Index: f.Index, Data: raw}
	msg := pb.Message{Type: pb.MsgApp, From: member, To: member, Term: f.Term, Index: f.BaseIndex, LogTerm: f.BaseTerm, Entries: []pb.Entry{entry}}
	var incarnation [16]byte
	rand.Read(incarnation[:])
	id, err := transferFor(cluster, boot, incarnation, msg)
	if err != nil {
		return pb.Entry{}, nil, err
	}
	transfer, err := s.receive(ctx, id, entry)
	if err != nil {
		return pb.Entry{}, nil, err
	}
	if err := in.WriteSegment(transfer, io.NewSectionReader(src, 0, src.Size())); err != nil {
		transfer.abort()
		return pb.Entry{}, nil, err
	}
	pin, err := transfer.finish()
	return entry, pin, err
}

func (r *segmentTransfer) Write(p []byte) (int, error) {
	n := len(p)
	for len(p) > 0 {
		part := min(len(p), maxAppendFrame)
		if err := r.fragment(r.id, r.offset, p[:part]); err != nil {
			return n - len(p), err
		}
		p = p[part:]
	}
	return n, nil
}
