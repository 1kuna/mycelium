package queue

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"time"

	"mycelium/internal/planner"
)

var ErrPlannerUnavailable = errors.New("queue planner unavailable")

type PlacementInputs struct {
	Snapshot planner.Snapshot
	Offers   any
}

type Project[T any] func(context.Context, *View[T], time.Time) (PlacementInputs, error)

// Plan is derived from one immutable committed view. The caller rechecks
// job revisions, session and capacity before applying any proposed start.
type Plan struct {
	Sequence uint64
	Decision planner.Plan
	Inputs   PlacementInputs
	starts   map[string][]planner.Start
	due      time.Time
	expires  map[string]time.Time
}

func (p *Plan) StartsFor(machine string) []planner.Start { return p.starts[machine] }

func (p *Plan) CurrentFor(machine string, revision uint64, now time.Time) bool {
	if p == nil || p.Sequence < revision {
		return false
	}
	for _, key := range []string{"", machine} {
		if at := p.expires[key]; !at.IsZero() && !at.After(now) {
			return false
		}
	}
	return true
}

type planPublication struct {
	plan    *Plan
	failed  uint64
	err     error
	changed chan struct{}
}

type planning[T any] struct {
	view    func() *View[T]
	project Project[T]
	clock   Clock
	current atomic.Pointer[planPublication]
	wake    chan struct{}
	done    chan struct{}
	stop    context.CancelFunc
}

func (q *Queue[T]) startPlanner(project Project[T]) *planning[T] {
	ctx, stop := context.WithCancel(context.Background())
	p := &planning[T]{
		view: q.View, project: project, clock: q.clock,
		wake: make(chan struct{}, 1), done: make(chan struct{}), stop: stop,
	}
	p.current.Store(&planPublication{changed: make(chan struct{})})
	go p.run(ctx)
	return p
}

func (p *planning[T]) expired(now time.Time) bool {
	current := p.current.Load().plan
	return current != nil && !current.due.IsZero() && !current.due.After(now)
}

func (q *Queue[T]) CurrentPlan() *Plan {
	if q.planner == nil {
		return nil
	}
	return q.planner.current.Load().plan
}

func (q *Queue[T]) WaitForPlan(ctx context.Context, machine string, minimum uint64) (*Plan, error) {
	if q.planner == nil {
		return nil, ErrPlannerUnavailable
	}
	for {
		publication := q.planner.current.Load()
		need := max(minimum, q.View().PlanRevision(machine))
		if plan := publication.plan; plan.CurrentFor(machine, need, q.clock.Now()) {
			return plan, nil
		}
		if publication.err != nil && publication.failed >= need {
			signal(q.planner.wake)
			return nil, publication.err
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-q.planner.done:
			return nil, ErrClosed
		case <-publication.changed:
		}
	}
}

func (p *planning[T]) run(ctx context.Context) {
	defer close(p.done)
	for ctx.Err() == nil {
		view, at := p.view(), p.clock.Now()
		input, err := p.project(ctx, view, at)
		if err != nil {
			// Keep serving a prior plan to machines for which it is current.
			publication := &planPublication{
				plan: p.current.Load().plan, failed: view.Sequence(),
				err: fmt.Errorf("project queue placement: %w", err), changed: make(chan struct{}),
			}
			close(p.current.Swap(publication).changed)
			select {
			case <-ctx.Done():
			case <-p.wake:
			}
			continue
		}
		result := planner.Place(input.Snapshot, planClock{at})
		plan := &Plan{
			Sequence: view.Sequence(), Decision: result, Inputs: input,
			expires: make(map[string]time.Time), starts: make(map[string][]planner.Start),
		}
		for _, start := range result.Starts {
			plan.starts[start.Machine] = append(plan.starts[start.Machine], start)
		}
		for _, reason := range result.Waiting {
			if reason.Until.After(at) {
				plan.expires[reason.Machine] = earlier(plan.expires[reason.Machine], reason.Until)
				plan.due = earlier(plan.due, reason.Until)
			}
		}
		publication := &planPublication{plan: plan, changed: make(chan struct{})}
		close(p.current.Swap(publication).changed)

		var timer *time.Timer
		var elapsed <-chan time.Time
		if !plan.due.IsZero() {
			timer = time.NewTimer(plan.due.Sub(p.clock.Now()))
			elapsed = timer.C
		}
		select {
		case <-ctx.Done():
		case <-p.wake:
		case <-elapsed:
		}
		if timer != nil {
			timer.Stop()
		}
	}
}

type planClock struct{ at time.Time }

func (c planClock) Now() time.Time { return c.at }

func earlier(a, b time.Time) time.Time {
	if a.IsZero() || b.Before(a) {
		return b
	}
	return a
}
