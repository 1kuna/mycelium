package files

import (
	"bufio"
	"context"
	"errors"
	"io"
	"math/bits"
	"net/http"
	"os"
	"sync"
	"time"

	"golang.org/x/sync/semaphore"

	"mycelium/v7/contract"
)

const askEvery = 8 * mib // with spare network

type startingKey struct{}
type aheadKey struct{}

// ahead is one input copied ahead of need.
type ahead struct {
	entry    *entry      // once its lock is held
	hurry    func()      // ends the copy's low disk priority
	replaced func() bool // another job is copied for now, and none here needs it
	end      func()
	gone     chan struct{} // closed once it ended and what it left is deleted
}

// entry is one cache entry's lock, and how many starting jobs need it.
type entry struct {
	*semaphore.Weighted
	wanted int // under giveWay.mu
}

// giveWay keeps copies from the NAS made ahead of need out of the way of what
// can't wait. They stand aside while a job starting here copies its inputs,
// except for the one it needs, which goes on at full speed. Otherwise they take
// turns, and keep asking the queue for a small reply. Once one is late the link
// is full, and they wait for a reply after each MiB until one is in time. Late
// is against what this machine's replies usually take while it copies nothing.
type giveWay struct {
	ask  func(context.Context) time.Duration // how long a reply took; nil without a queue
	turn chan struct{}

	mu       sync.Mutex
	starting int
	ahead    int
	changed  chan struct{} // closed when starting, ahead or an entry's wanted changes
	timing   bool          // a reply while nothing is copied
	idle     [65]int       // such replies by bits.Len64 of the time they took

	// Of whoever has the turn.
	full  bool
	read  int // since asking
	asked time.Time
	reply chan time.Duration // nil once it came
}

func newGiveWay(t contract.Transfer) *giveWay {
	g := &giveWay{turn: make(chan struct{}, 1), changed: make(chan struct{}), full: true}
	if queue, ok := t.(*transfer); ok {
		g.ask = queue.ping
	}
	return g
}

// ping times a small reply. A queue that refuses to answer has nothing to make
// way for: 0.
func (t *transfer) ping(ctx context.Context) time.Duration {
	start := time.Now()
	res, done, err := t.do(ctx, &pace{}, http.MethodGet, "/api/ping", nil, 0, nil)
	if err == nil {
		defer done()
		io.Copy(io.Discard, res.Body)
	} else if !errors.Is(err, errStalled) {
		return 0
	}
	return time.Since(start)
}

// Idle times one of the queue's replies if nothing is being copied here, to
// learn what is usual for this machine.
func (s *Stager) Idle(ctx context.Context) {
	g := s.giveWay
	g.mu.Lock()
	changed := g.changed
	skip := s.nas == "" || g.ask == nil || g.timing || g.starting+g.ahead > 0
	g.timing = g.timing || !skip
	g.mu.Unlock()
	if skip {
		return
	}
	took := g.ask(ctx)
	g.mu.Lock()
	defer g.mu.Unlock()
	g.timing = false
	if took > 0 && changed == g.changed {
		g.idle[bits.Len64(uint64(took))]++
	}
}

// late reports a reply that takes well over the median one while nothing is
// copied: never under twice as long, always from four times. The median holds
// through spells of other machines' traffic. Without one yet this is it: a copy's first
// question waits until nothing is under way.
func (g *giveWay) late(took time.Duration) bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	total, below := 0, 0
	for _, n := range g.idle {
		total += n
	}
	for size, n := range g.idle {
		if below += n; 2*below > total {
			return bits.Len64(uint64(took)) > size+1
		}
	}
	if took > 0 {
		g.idle[bits.Len64(uint64(took))]++
	}
	return false
}

// needs notes that a job starting here, or a copy ahead of one, needs e, until
// the returned func.
func (g *giveWay) needs(ctx context.Context, e *entry) func() {
	starting := ctx.Value(startingKey{}) != nil
	add := func(n int) {
		g.mu.Lock()
		defer g.mu.Unlock()
		if starting {
			g.starting += n
			e.wanted += n
		} else {
			g.ahead += n
		}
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
			if r.alone != r.g.full {
				r.alone = r.g.full
				readAhead(r.f, !r.alone)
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

// took counts n bytes read, and waits for the queue's reply on a full link.
func (g *giveWay) took(ctx context.Context, e *entry, n int) {
	if n == 0 {
		return
	}
	if g.ask == nil {
		g.full = false
		return
	}
	g.read += n
	if g.reply == nil && (g.full || g.read >= askEvery) {
		reply := make(chan time.Duration, 1)
		g.reply, g.asked, g.read = reply, time.Now(), n
		go func() { reply <- g.ask(context.WithoutCancel(ctx)) }()
	}
	if g.reply == nil || g.full && g.read < mib {
		return
	}
	if !g.full && !g.late(time.Since(g.asked)) {
		select {
		case took := <-g.reply:
			g.full, g.reply = g.late(took), nil
		default:
		}
		return
	}
	g.full = true
	for {
		wanted, _, changed := g.state(e)
		if wanted {
			return
		}
		select {
		case took := <-g.reply:
			g.full, g.reply = g.late(took), nil
			return
		case <-changed:
		case <-ctx.Done():
			return
		}
	}
}
