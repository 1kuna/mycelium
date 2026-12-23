package core

import (
	"bytes"
	"cmp"
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"mycelium/v7/contract"
	environment "mycelium/v7/env"
	"mycelium/v7/internal/launch"
	"mycelium/v7/learn"
	"mycelium/v7/plan"
)

// rig is one queue under test, over either engine. Tests drive it through
// the calls workers and consumers make, so what they prove about the paged
// engine holds for the plain one that replaces it.
type rig struct {
	contract.Queue
	*env
	returned   bool
	generation contract.TerminalGeneration
	openMember func() (*Member, func())
	closeQueue func()
}

func eachEngine(t *testing.T, test func(*testing.T, *rig)) {
	for _, returned := range []bool{false, true} {
		t.Run(fmt.Sprintf("returned=%t", returned), func(t *testing.T) {
			t.Parallel()
			e := newEnv(t)
			e.cfg.Variants, e.cfg.Register = environment.Variants, environment.Register
			test(t, newRig(t, e, returned))
		})
	}
}

func newRig(t *testing.T, e *env, returned bool) *rig {
	t.Helper()
	e.cfg.Learn = learn.Build
	if e.cfg.Planner == e.planner { // the stand-in only suits tests of one queue
		e.cfg.Planner = plan.New()
	}
	r := &rig{env: e, returned: returned}
	if returned {
		r.openMember, r.generation = returnedMemberFixture(t, e.cfg)
	} else {
		must(t, e.q.Close())
	}
	r.open(t)
	r.load(t)
	return r
}

// open starts the queue without the state it rebuilds in the background.
func (r *rig) open(t *testing.T) {
	t.Helper()
	if r.returned {
		r.Queue, r.closeQueue = r.openMember()
		last := r.Queue
		t.Cleanup(func() {
			// Whatever a test leaves in the paged queue must survive a move.
			if r.Queue == last && !t.Failed() {
				r.convert(t, context.Background())
			}
		})
		return
	}
	r.env.open()
	q := r.env.q
	// Plan only when the test says so, not whenever the scheduler gets to it.
	q.wg.Wait()
	q.mu.Lock()
	q.planning = true
	q.mu.Unlock()
	r.Queue, r.closeQueue = q, func() { must(t, q.Close()) }
}

func (r *rig) load(t *testing.T) {
	t.Helper()
	if m, ok := r.Queue.(*Member); ok {
		must(t, m.memberOwner.(*terminalOwner).restoreProjections())
	}
}

func (r *rig) restart(t *testing.T) {
	t.Helper()
	r.closeQueue()
	r.open(t)
	r.load(t)
}

func (r *rig) plan(t *testing.T) {
	t.Helper()
	r.clock.Advance(time.Second)
	must(t, r.Tick(t.Context()))
}

// react lets the queue plan for what it was just told. The plain engine
// plans at once if that asked for a plan; the paged one at its next tick.
func (r *rig) react(t *testing.T) {
	t.Helper()
	if r.returned {
		must(t, r.Tick(t.Context()))
		return
	}
	q := r.env.q
	q.mu.Lock()
	asked := q.dirty
	q.dirty = false
	q.mu.Unlock()
	if asked {
		must(t, q.planPass())
	}
}

func (r *rig) queue(t *testing.T, s contract.Spec) contract.Job {
	t.Helper()
	j, err := r.Submit(t.Context(), contract.SubmitRequest{Spec: s})
	must(t, err)
	return j
}

func (r *rig) read(t *testing.T, id string) contract.Job {
	t.Helper()
	j, err := r.Job(t.Context(), id)
	must(t, err)
	return j
}

// station is one worker's side of the check-in exchange.
type station struct {
	r *rig
	contract.Checkin
	staged [][]byte
	moved  bool // follows a plain queue, which numbers no rounds
}

func (r *rig) station(machine string) *station {
	c := workerRound(0)
	c.Machine, c.Session, c.Ledger = machine, machine+"-session", machine+"-ledger"
	c.TerminalGeneration = r.generation.Generation
	if r.returned {
		c.ControlBytes = contract.ControlBytes
	}
	return &station{r: r, Checkin: c}
}

// report sends the next round and returns the reply as it came.
func (s *station) report(t *testing.T, attempts ...contract.AttemptReport) contract.CheckinReply {
	t.Helper()
	s.Sample.Sequence++
	if !s.moved {
		s.Round++
	}
	s.Sample.At = s.r.clock.Now()
	s.Attempts = attempts
	return s.send(t)
}

func (s *station) send(t *testing.T) contract.CheckinReply {
	t.Helper()
	reply, err := s.r.Queue.Checkin(t.Context(), s.Checkin)
	must(t, err)
	if s.r.returned && (reply.Binding == nil || reply.Binding.Generation != s.r.generation.Generation) {
		t.Fatalf("missing returned binding: %+v", reply)
	}
	s.Inventory = nil
	return reply
}

// exchange reports, and stages a launch the queue offers so that the reply
// carries its start.
func (s *station) exchange(t *testing.T, attempts ...contract.AttemptReport) contract.CheckinReply {
	t.Helper()
	reply := s.report(t, attempts...)
	if len(reply.Offers) == 0 {
		return reply
	}
	s.staged = nil
	for _, v := range reply.Offers {
		var body bytes.Buffer
		must(t, s.r.Queue.(*Member).FetchLaunch(t.Context(), contract.LaunchRequest{Machine: s.Machine, Session: s.Session, Ledger: s.Ledger, Version: v}, &body))
		s.staged = append(s.staged, body.Bytes())
	}
	s.Staged = reply.Offers
	reply = s.report(t, attempts...)
	s.Staged = nil
	return reply
}

// start exchanges once and requires exactly one start.
func (s *station) start(t *testing.T, attempts ...contract.AttemptReport) contract.AttemptRef {
	t.Helper()
	var refs []contract.AttemptRef
	for _, d := range s.exchange(t, attempts...).Directives {
		if d.Action == contract.ActStart {
			refs = append(refs, d.Ref)
		}
	}
	if len(refs) != 1 {
		view, err := s.r.View(t.Context())
		must(t, err)
		t.Fatalf("%d starts on %s, want one; plan reasons %+v", len(refs), s.Machine, view.Plan.Reasons)
	}
	return refs[0]
}

// idle exchanges once and requires that nothing starts.
func (s *station) idle(t *testing.T, attempts ...contract.AttemptReport) contract.CheckinReply {
	t.Helper()
	reply := s.report(t, attempts...)
	if d := find(reply, contract.ActStart); d != nil || len(reply.Offers) != 0 {
		t.Fatalf("%s was given work: offers %+v, start %+v", s.Machine, reply.Offers, d)
	}
	return reply
}

func (s *station) finish(t *testing.T, r contract.AttemptResult) {
	t.Helper()
	r.Machine, r.Session = s.Machine, s.Session
	if r.Success {
		r.Outcome = cmp.Or(r.Outcome, contract.OutcomeAccepted)
		if r.StartedAt == nil {
			at := s.r.clock.Now()
			r.StartedAt = &at
		}
	}
	must(t, s.r.Queue.Complete(t.Context(), r))
}

// launch returns what a start directive runs, wherever this engine keeps it.
func (s *station) launch(t *testing.T, d *contract.Directive) contract.Launch {
	t.Helper()
	if d.Launch != nil {
		return *d.Launch
	}
	size := binary.BigEndian.Uint32(s.staged[d.Permit.Ordinal])
	var header launch.Header
	must(t, json.Unmarshal(s.staged[d.Permit.Ordinal][4:4+size], &header))
	return header.Launch
}
