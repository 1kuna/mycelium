package files

import (
	"context"
	"io"
	"time"

	"mycelium/v7/contract"
)

// NASCopyBudget paces background copies sharing the queue's local disk. It
// spaces bounded reads across all copy streams and never holds the permit
// while a stream is blocked in disk or NAS I/O.
type NASCopyBudget struct {
	clock contract.Clock
	gate  chan struct{}
	next  time.Time // protected by gate
	rate  int64
	chunk int
}

// NewNASCopyBudget paces background copies. A nonpositive rate disables pacing.
func NewNASCopyBudget(bytesPerSecond int64, clock contract.Clock) *NASCopyBudget {
	if bytesPerSecond <= 0 {
		return nil
	}
	return &NASCopyBudget{
		clock: clock, gate: make(chan struct{}, 1), rate: bytesPerSecond,
		chunk: int(max(1, min(64<<10, bytesPerSecond/100))),
	}
}

func (b *NASCopyBudget) reader(ctx context.Context, src io.Reader) io.Reader {
	r := contextReader{ctx, src}
	if b == nil {
		return r
	}
	return budgetReader{budget: b, src: r}
}

// PaceWrite shares the background copy allowance with a producer that
// streams verified pages into a destination.
func (b *NASCopyBudget) PaceWrite(ctx context.Context, dst io.Writer, p []byte) (int, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if b == nil {
		return dst.Write(p)
	}
	var written int
	for len(p) != 0 {
		size := min(len(p), b.chunk)
		if err := b.permit(ctx, size); err != nil {
			return written, err
		}
		n, err := dst.Write(p[:size])
		written += n
		if err != nil {
			return written, err
		}
		if n != size {
			return written, io.ErrShortWrite
		}
		p = p[n:]
	}
	return written, nil
}

type budgetReader struct {
	budget *NASCopyBudget
	src    contextReader
}

func (r budgetReader) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, r.src.ctx.Err()
	}
	p = p[:min(len(p), r.budget.chunk)]
	if err := r.budget.permit(r.src.ctx, len(p)); err != nil {
		return 0, err
	}
	return r.src.Read(p)
}

func (b *NASCopyBudget) permit(ctx context.Context, size int) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case b.gate <- struct{}{}:
	}
	defer func() { <-b.gate }()
	if delay := b.next.Sub(b.clock.Now()); delay > 0 {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-b.clock.After(delay):
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	// Charge the requested bytes before the read and discard unused time
	// when idle, so the next pass cannot spend accumulated credit.
	ns := int64(size) * int64(time.Second)
	b.next = b.clock.Now().Add(time.Duration(1 + (ns-1)/b.rate))
	return nil
}
