package shared

import (
	"context"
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

// Driver gives a queue node one Raft owner. Peer messages and ticks can
// advance an in-flight decision while the requesting goroutine waits.
type Driver struct {
	node       *Node
	term       atomic.Uint64
	events     chan func()
	control    chan func()
	background chan func()
	closed     chan struct{}
	closeErr   error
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
		control: make(chan func()), background: make(chan func()),
	}
	d.term.Store(n.LeaderTerm())
	go d.run()
	return d
}

func (d *Driver) run() {
	defer close(d.closed)
	defer func() { d.closeErr = d.node.Close() }()
	for !d.node.progress.stopped() {
		control, background := d.control, d.background
		if d.node.queue.pending != nil {
			control, background = nil, nil
		}
		// Prefer already waiting control requests over background work.
		// Keep peer traffic eligible even under sustained admission load.
		select {
		case event := <-d.events:
			event()
		case admit := <-control:
			admit()
		default:
			select {
			case <-d.node.progress.done:
				return
			case event := <-d.events:
				event()
			case admit := <-control:
				admit()
			case admit := <-background:
				admit()
			}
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
	return d.submit(ctx, term, Control, nil, fn)
}

func (d *Driver) Write(ctx context.Context, term uint64, priority Priority, op store.Operation, fn func(*store.Tx) ([]byte, error)) (Reply, error) {
	return d.submit(ctx, term, priority, &op, fn)
}

func (d *Driver) submit(ctx context.Context, term uint64, priority Priority, op *store.Operation, fn func(*store.Tx) ([]byte, error)) (Reply, error) {
	queue := d.control
	if priority == Background {
		queue = d.background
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
	select {
	case <-ctx.Done():
		return Reply{}, ctx.Err()
	case <-stopped:
		return Reply{}, ErrWithdrawn
	case queue <- func() {
		r, err := d.node.admit(ctx, term, op, fn)
		result <- admission{r, err}
	}:
	}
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
