package shared

import (
	"container/list"
	"context"
	"sync"
	"sync/atomic"

	"mycelium/v7/store"
)

// Priority orders requests waiting behind a decision. Check-ins and control
// go first. Logs and maintenance yield between batches.
type Priority uint8

const (
	Control Priority = iota
	Background
)

// Count turns rather than elapsed time so the bound also holds during a
// burst at one clock instant. Under contention control gets eight of nine.
const controlBurst = 8

// Driver gives a queue node one Raft owner. Peer messages and ticks can
// advance an in-flight decision while the requesting goroutine waits.
type Driver struct {
	node     *Node
	term     atomic.Uint64
	events   chan func()
	wake     chan struct{}
	closed   chan struct{}
	closeErr error

	// mu protects the two waiting lists, never Raft or SQLite work.
	mu                  sync.Mutex
	control, background list.List
	controls            int
}

func OpenDriver(path, queuePath string, cfg Config) (*Driver, error) {
	n, err := OpenQueue(path, queuePath, cfg)
	if err != nil {
		return nil, err
	}
	return startDriver(n), nil
}

func startDriver(n *Node) *Driver {
	d := &Driver{
		node: n, events: make(chan func()), closed: make(chan struct{}),
		wake: make(chan struct{}, 1),
	}
	d.term.Store(n.LeaderTerm())
	go d.run()
	return d
}

// next takes the oldest waiter in the selected class. Count every turn,
// including refusals, so a flood of stale requests cannot starve a peer.
func (d *Driver) next() func() {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.background.Len() > 0 && (d.control.Len() == 0 || d.controls >= controlBurst) {
		d.controls = 0
		return d.background.Remove(d.background.Front()).(func())
	}
	if d.control.Len() > 0 {
		d.controls = min(d.controls+1, controlBurst)
		return d.control.Remove(d.control.Front()).(func())
	}
	return nil
}

func (d *Driver) run() {
	defer close(d.closed)
	defer func() { d.closeErr = d.node.Close() }()
	for !d.node.progress.stopped() {
		var wake <-chan struct{}
		if d.node.queue.pending == nil {
			if admit := d.next(); admit != nil {
				admit()
				// A rejected or cancelled request must also yield to peers.
				select {
				case event := <-d.events:
					event()
				default:
				}
				continue
			}
			wake = d.wake
		}
		select {
		case <-d.node.progress.done:
			return
		case event := <-d.events:
			event()
		case <-wake:
		}
	}
}

func (d *Driver) Close() error {
	d.node.progress.withdraw()
	<-d.closed
	return d.closeErr
}

// LeaderTerm is an admission hint. The owner rechecks it before each
// barrier and proposal, including after a wait behind another decision.
func (d *Driver) LeaderTerm() uint64 {
	if d.node.progress.stopped() {
		return 0
	}
	return d.term.Load()
}

func (d *Driver) event(fn func() error) error {
	result := make(chan error, 1)
	select {
	case <-d.node.progress.done:
		return ErrWithdrawn
	case d.events <- func() {
		err := fn()
		d.term.Store(d.node.LeaderTerm())
		result <- err
	}:
		// A Step caller owns the frame until the owner has consumed it.
		return <-result
	}
}

func (d *Driver) Tick() error {
	return d.event(d.node.Tick)
}

func (d *Driver) Step(from uint64, data []byte) error {
	return d.event(func() error { return d.node.Step(from, data) })
}

func (d *Driver) Read(ctx context.Context, term uint64, fn func(*store.Tx) ([]byte, error)) (Reply, error) {
	return d.submit(ctx, term, Control, nil, fn, nil)
}

// CurrentSnapshot runs a potentially long read off the owner after a fresh
// quorum barrier. The owner closes the barrier's term signal on step-down
// before persisting the new term, while LeaderTerm can still report the old
// one. Discard everything produced by fn if the final check fails.
func (d *Driver) CurrentSnapshot(ctx context.Context, term uint64, fn func(*store.Tx) error) error {
	var lost <-chan struct{}
	_, err := d.Read(ctx, term, func(*store.Tx) ([]byte, error) {
		lost = d.node.queue.lost
		return nil, nil
	})
	if err != nil {
		return err
	}
	err = d.LocalSnapshot(fn)
	if d.node.progress.stopped() {
		return ErrWithdrawn
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-lost:
		return ErrUnavailable
	default:
		return err
	}
}

// LocalSnapshot lets a new leader rebuild private state outside the Raft
// owner. The snapshot can be stale. Validate its sequence with Read before
// publishing it or using it to answer a request.
func (d *Driver) LocalSnapshot(fn func(*store.Tx) error) error {
	return d.node.queue.Read(fn)
}

// Write prepares private copies in fn. On a new commit, publish installs
// them at the applied queue sequence before Raft advances or a reply can
// escape. It must be local and bounded. It can run after cancellation, so
// both callbacks must own their data independently of the waiting caller.
func (d *Driver) Write(ctx context.Context, term uint64, priority Priority, op store.Operation, fn func(*store.Tx) ([]byte, error), publish func(uint64)) (Reply, error) {
	return d.submit(ctx, term, priority, &op, fn, publish)
}

func (d *Driver) submit(ctx context.Context, term uint64, priority Priority, op *store.Operation, fn func(*store.Tx) ([]byte, error), publish func(uint64)) (Reply, error) {
	queue := &d.control
	if priority == Background {
		queue = &d.background
	}
	if term == 0 || term != d.LeaderTerm() {
		return Reply{}, ErrUnavailable
	}
	type admission struct {
		request *Request
		err     error
	}
	result := make(chan admission, 1)
	stopped := d.node.progress.done
	d.mu.Lock()
	entry := queue.PushBack(func() {
		r, err := d.node.admit(ctx, term, op, fn, publish)
		result <- admission{r, err}
	})
	d.mu.Unlock()
	select {
	case d.wake <- struct{}{}:
	default:
	}
	defer func() {
		// Remove is a no-op once the owner has taken the request.
		d.mu.Lock()
		queue.Remove(entry)
		d.mu.Unlock()
	}()
	select {
	case <-ctx.Done():
		return Reply{}, ctx.Err()
	case <-stopped:
		return Reply{}, ErrWithdrawn
	case a := <-result:
		if a.err != nil {
			return Reply{}, a.err
		}
		return a.request.Wait()
	}
}
