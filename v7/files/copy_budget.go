package files

import (
	"context"
	"fmt"
	"io"
	"sync"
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

	spaceMu  sync.Mutex
	reserved uint64 // promised space on the configured cold volume
	released uint64 // changes whenever a reservation ends
}

// NewNASCopyBudget coordinates copies sharing a NAS. A nonpositive rate
// disables pacing while leaving space admission active.
func NewNASCopyBudget(bytesPerSecond int64, clock contract.Clock) *NASCopyBudget {
	return &NASCopyBudget{
		clock: clock, gate: make(chan struct{}, 1), rate: bytesPerSecond,
		chunk: int(max(1, min(64<<10, bytesPerSecond/100))),
	}
}

type nasFloorError struct {
	space contract.VolumeFloor
}

func (e *nasFloorError) Error() string {
	return fmt.Sprintf("NAS space hold (%d free bytes, %d floor bytes)", e.space.FreeBytes, e.space.FloorBytes)
}

func (e *nasFloorError) atFloor() bool { return e.space.FreeBytes <= e.space.FloorBytes }

func (e *nasFloorError) Unwrap() error { return ErrNoRoom }

// reserve accounts for each temporary file until it is published or removed.
// If a reservation ended during the free-space sample, take a fresh sample
// before admitting another write. Other NAS clients can still consume space.
func (b *NASCopyBudget) reserve(size, floor uint64, disk func() (uint64, uint64, error)) (func(), error) {
	if b == nil {
		b = new(NASCopyBudget)
	}
	for {
		b.spaceMu.Lock()
		released := b.released
		b.spaceMu.Unlock()

		free, total, err := disk()
		if err != nil {
			return nil, err
		}
		need := floor
		if need == 0 {
			need = Floor(total)
		}
		b.spaceMu.Lock()
		if b.released != released {
			b.spaceMu.Unlock()
			continue
		}
		if free < need || b.reserved > free-need || size > free-need-b.reserved {
			b.spaceMu.Unlock()
			return nil, &nasFloorError{space: contract.VolumeFloor{FreeBytes: free, FloorBytes: need}}
		}
		b.reserved += size
		b.spaceMu.Unlock()
		return func() {
			b.spaceMu.Lock()
			b.reserved -= size
			b.released++
			b.spaceMu.Unlock()
		}, nil
	}
}

func (b *NASCopyBudget) reader(ctx context.Context, src io.Reader) io.Reader {
	r := contextReader{ctx, src}
	if b == nil || b.rate <= 0 {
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
	if b == nil || b.rate <= 0 {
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
