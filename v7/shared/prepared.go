package shared

import (
	"context"
	"crypto/rand"
	"errors"
	"io"
	"log"
	"os"

	pb "go.etcd.io/raft/v3/raftpb"
	"mycelium/v7/internal/command"
	"mycelium/v7/internal/paged"
)

// Replay runs the same versioned executor at the supplied base. An
// implementation receives a verified, seekable copy of the original
// request, never an expanded write set.
type Replay func(context.Context, command.Input, *io.SectionReader, command.Facts) (paged.Seal, error)

type preparedMember struct {
	data   *paged.Store
	files  *segments
	replay Replay
}

func commandBinding(root paged.Root, in command.Input, f command.Facts) (paged.Binding, error) {
	if f.BaseIndex != root.Index || f.BaseTerm != root.Term || f.Sequence != root.Sequence || f.BaseRoot != root.Digest ||
		f.Index != root.Index+1 || f.Term < root.Term || f.Steps == 0 || f.Verdict != 1 {
		return paged.Binding{}, paged.ErrBase
	}
	return paged.Binding{Base: root, Next: paged.Position{Index: f.Index, Term: f.Term, Sequence: f.Sequence + 1}, Command: in.ExecutionID(f)}, nil
}

func checkSeal(b paged.Binding, f command.Facts, seal paged.Seal) error {
	if seal.Root.Position != b.Next || seal.Root.Cluster != b.Base.Cluster || seal.Root.Version != b.Base.Version ||
		seal.Root.Digest != f.ResultRoot || seal.Effects != f.Effects || seal.Steps != f.Steps {
		return command.ErrIntegrity
	}
	return nil
}

func (m *preparedMember) execute(ctx context.Context, entry pb.Entry, b paged.Binding) (paged.Seal, error) {
	pin, err := m.files.pin(entry.Data)
	if err != nil {
		return paged.Seal{}, err
	}
	defer pin.Close()
	raw := "receiving-" + rand.Text()
	dir := m.files.root
	spool, err := dir.OpenFile(raw, os.O_CREATE|os.O_EXCL|os.O_RDWR, 0600)
	if err != nil {
		return paged.Seal{}, err
	}
	defer dir.Remove(raw)
	defer spool.Close()
	in, f, err := pin.decode(spool, entry.Data)
	if err != nil {
		return paged.Seal{}, err
	}
	n, err := in.Size()
	if err != nil {
		return paged.Seal{}, err
	}
	seal, err := m.replay(ctx, in, io.NewSectionReader(spool, 0, int64(n)), f)
	if err != nil {
		return paged.Seal{}, err
	}
	return seal, checkSeal(b, f, seal)
}

func (m *preparedMember) validate(ctx context.Context, entry pb.Entry) (confirmation, error) {
	in, f, err := command.Inspect(entry.Data)
	if err != nil || f.Index != entry.Index || f.Term != entry.Term {
		return confirmation{}, errors.Join(err, paged.ErrBase)
	}
	b, err := commandBinding(m.data.Current(), in, f)
	if err != nil {
		return confirmation{}, err
	}
	seal, err := m.execute(ctx, entry, b)
	if err != nil {
		return confirmation{}, err
	}
	if err := m.data.Confirm(ctx, b, seal); err != nil {
		return confirmation{}, err
	}
	return confirmationFor(b.Base.Cluster, entry), nil
}

func (m *preparedMember) applyCommitted(ctx context.Context, entry pb.Entry) error {
	in, f, err := command.Inspect(entry.Data)
	if err != nil || f.Index != entry.Index || f.Term != entry.Term {
		return errors.Join(err, paged.ErrBase)
	}
	b, err := commandBinding(m.data.Current(), in, f)
	if err != nil {
		return err
	}
	seal, err := m.data.ConfirmedSeal(ctx, b)
	if errors.Is(err, paged.ErrMissing) {
		seal, err = m.execute(ctx, entry, b)
	}
	if err != nil {
		return err
	}
	if err := checkSeal(b, f, seal); err != nil {
		return err
	}
	if err := m.data.Publish(ctx, b, seal); err != nil {
		return err
	}
	// Each applied command leaves a generation behind. Free a bounded
	// piece of what is no longer reachable before the next one.
	if err := m.data.Reclaim(ctx); err != nil && !errors.Is(err, paged.ErrBusy) {
		log.Printf("queue: reclaim: %v", err)
	}
	return nil
}
