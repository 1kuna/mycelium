package files

import (
	"bufio"
	"context"
	"errors"
	"io"
	"net/http"
	"os"
	"sync"
	"time"

	"golang.org/x/sync/semaphore"

	"mycelium/v7/contract"
)

const (
	// fullLink is how late a reply shows a full link: the delay a background
	// transfer may add at most (RFC 6817).
	fullLink   = 100 * time.Millisecond
	largePiece = 8 * mib
)

type startingKey struct{}
type aheadKey struct{}

// ahead is one input copied ahead of need.
type ahead struct {
	entry *entry // once its lock is held
	hurry func() // ends the copy's low disk priority
}

// entry is one cache entry's lock, and how many starting jobs need it.
type entry struct {
	*semaphore.Weighted
	wanted int // under giveWay.mu
}

// giveWay keeps copies from the NAS made ahead of need out of the way of what
// can't wait. They stand aside while a job starting here copies its inputs,
// except for the one it needs, which goes on at full speed. Otherwise they take
// turns, and ask the queue for a small reply with every piece: while replies
// come late the link is full, and the pieces are small and wait for them.
type giveWay struct {
	ask  func(context.Context) (late bool) // nil without a queue
	turn chan struct{}

	mu       sync.Mutex
	starting int
	changed  chan struct{} // closed when starting or an entry's wanted changes

	// Of whoever has the turn.
	piece, read int
	reply       chan bool
}

func newGiveWay(t contract.Transfer) *giveWay {
	g := &giveWay{turn: make(chan struct{}, 1), changed: make(chan struct{}), piece: mib}
	if queue, ok := t.(*transfer); ok {
		g.ask = queue.late
	}
	return g
}

// late asks for a small reply. A queue that refuses to answer has nothing to
// make way for.
func (t *transfer) late(ctx context.Context) bool {
	start := time.Now()
	res, done, err := t.do(ctx, &pace{}, http.MethodGet, "/api/ping", nil, 0, nil)
	if err != nil {
		return errors.Is(err, errStalled)
	}
	defer done()
	io.Copy(io.Discard, res.Body)
	return time.Since(start) > fullLink
}

// starts notes that a job starting here needs e, until the returned func.
func (g *giveWay) starts(ctx context.Context, e *entry) func() {
	if ctx.Value(startingKey{}) == nil {
		return func() {}
	}
	add := func(n int) {
		g.mu.Lock()
		defer g.mu.Unlock()
		g.starting += n
		e.wanted += n
		close(g.changed)
		g.changed = make(chan struct{})
	}
	add(1)
	return func() { add(-1) }
}

func (g *giveWay) state(e *entry) (wanted, starting bool, changed chan struct{}) {
	g.mu.Lock()
	defer g.mu.Unlock()
	return e.wanted > 0, g.starting > 0, g.changed
}

// reader is f, giving way if ctx is that of a copy made ahead of need.
func (g *giveWay) reader(ctx context.Context, f *os.File, size int64) io.Reader {
	a, _ := ctx.Value(aheadKey{}).(*ahead)
	if a == nil {
		return f
	}
	return bufio.NewReaderSize(&givingWay{g: g, ctx: ctx, a: a, f: f}, int(min(max(size, 1), mib)))
}

type givingWay struct {
	g       *giveWay
	ctx     context.Context
	a       *ahead
	f       *os.File
	alone   bool // no readahead
	hurried bool
}

func (r *givingWay) Read(p []byte) (int, error) {
	if !r.hurried {
		mine, err := r.g.await(r.ctx, r.a.entry)
		if err != nil {
			return 0, err
		}
		if mine {
			defer func() { <-r.g.turn }()
			// The kernel reads several MiB ahead, too much for a full link.
			if alone := r.g.piece == mib; alone != r.alone {
				r.alone = alone
				readAhead(r.f, !alone)
			}
			n, err := r.f.Read(p)
			r.g.took(r.ctx, r.a.entry, n)
			return n, err
		}
		r.hurried = true
		readAhead(r.f, true)
		r.a.hurry()
	}
	return r.f.Read(p)
}

// await returns with the turn, or without it once a starting job needs e.
func (g *giveWay) await(ctx context.Context, e *entry) (mine bool, err error) {
	for {
		wanted, starting, changed := g.state(e)
		if wanted {
			return false, nil
		}
		turn := g.turn
		if starting {
			turn = nil
		}
		select {
		case turn <- struct{}{}:
			return true, nil
		case <-changed:
		case <-ctx.Done():
			return false, ctx.Err()
		}
	}
}

// took counts n bytes read, and after each piece waits for the reply asked for
// when the piece began.
func (g *giveWay) took(ctx context.Context, e *entry, n int) {
	if n == 0 {
		return
	}
	if g.ask == nil {
		g.piece = largePiece
		return
	}
	if g.reply == nil {
		reply := make(chan bool, 1)
		g.reply = reply
		go func() { reply <- g.ask(context.WithoutCancel(ctx)) }()
	}
	if g.read += n; g.read < g.piece {
		return
	}
	for {
		wanted, _, changed := g.state(e)
		if wanted {
			return
		}
		select {
		case late := <-g.reply:
			g.reply, g.read = nil, 0
			if g.piece = min(2*g.piece, largePiece); late {
				g.piece = mib
			}
			return
		case <-changed:
		case <-ctx.Done():
			return
		}
	}
}
