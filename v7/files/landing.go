package files

import (
	"context"
	"io"

	"mycelium/v7/contract"
)

// landing tells a hold how much of its write is on disk. Free space shows
// those bytes already, so a hold that still asked for them would keep other
// work out of the same room twice.
type landing struct {
	hold       contract.DiskReservation
	peak       uint64
	n, settled uint64
}

type landingKey struct{}

// withLanding has the copies made under the returned context settle hold.
func withLanding(ctx context.Context, hold contract.DiskReservation, peak uint64) context.Context {
	return context.WithValue(ctx, landingKey{}, &landing{hold: hold, peak: peak})
}

func landingOf(ctx context.Context) *landing {
	l, _ := ctx.Value(landingKey{}).(*landing)
	return l
}

// move has l go on with the next hold of the same write.
func (l *landing) move(hold contract.DiskReservation, peak uint64) {
	*l = landing{hold: hold, peak: peak}
}

func (l *landing) add(n int) {
	if l != nil {
		l.to(l.n + uint64(max(n, 0)))
	}
}

func (l *landing) at() uint64 {
	if l == nil {
		return 0
	}
	return l.n
}

// to says n bytes are on disk. Each change replans the machine's work, so
// small ones wait.
func (l *landing) to(n uint64) {
	if l == nil {
		return
	}
	l.n = n
	if l.hold != nil && (n < l.settled || n-l.settled > l.peak/50) {
		Settle(l.hold, n)
		l.settled = n
	}
}

// landingReader reads what is about to be written, until ctx ends.
type landingReader struct {
	ctx context.Context
	r   io.Reader
}

func (r landingReader) Read(p []byte) (int, error) {
	n, err := contextReader{r.ctx, r.r}.Read(p)
	landingOf(r.ctx).add(n)
	return n, err
}
