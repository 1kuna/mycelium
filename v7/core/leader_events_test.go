package core

import (
	"context"
	"errors"
	"reflect"
	"testing"
	"testing/synctest"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/shared"

	pb "go.etcd.io/raft/v3/raftpb"
)

// Each call must generate its own ReadIndex before it can answer.
func quorumRead[T any](v *voters, method string, call func() (T, error)) (T, error) {
	v.t.Helper()
	var result T
	var err error
	done := make(chan struct{})
	go func() { result, err = call(); close(done) }()
	synctest.Wait()
	if len(v.wire) == 0 {
		v.t.Fatalf("%s bypassed fresh quorum", method)
	}
	v.drain()
	select {
	case <-done:
		return result, err
	default:
		v.t.Fatalf("%s stalled after quorum", method)
		return result, err
	}
}

func TestLeaderWait(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := newEnv(t)
		ctx := t.Context()
		job := e.submit(spec("live"))
		ended := e.submit(spec("retained"))
		if _, err := e.q.Cancel(ctx, ended.ID); err != nil {
			t.Fatal(err)
		}
		e.q.wg.Wait()
		v := newVoters(t, e)
		l, stale := v.open(e.cfg), v.open(e.cfg)
		req := contract.WaitRequest{IDs: []string{ended.ID[:12]}}
		want, err := e.q.Wait(ctx, req)
		if err != nil {
			t.Fatal(err)
		}
		got, err := quorumRead(v, "Wait", func() (contract.WaitReply, error) { return l.Wait(ctx, req) })
		if err != nil || !reflect.DeepEqual(got, want) {
			t.Fatalf("retained wait differs from standalone: %+v, want %+v, err %v", got, want, err)
		}
		req.IDs = []string{"missing"}
		if _, err := quorumRead(v, "negative Wait", func() (contract.WaitReply, error) { return l.Wait(ctx, req) }); code(err) != contract.CodeJobUnknown {
			t.Fatalf("unknown job: %v", err)
		}

		req = contract.WaitRequest{IDs: []string{job.ID[:12]}, After: map[string]uint64{job.ID: l.q.jobs[job.ID].Revision}, Seconds: 60}
		done := make(chan struct{})
		go func() { got, err = l.Wait(ctx, req); close(done) }()
		v.drain()
		write := make(chan error, 1)
		go func() { _, err := l.Cancel(WithOperationID(ctx, "cancel"), job.ID); write <- err }()
		v.holdProposal()
		select {
		case <-done:
			t.Fatal("wait escaped before committed revision")
		default:
		}
		v.drain()
		if err := <-write; err != nil {
			t.Fatal(err)
		}
		select {
		case <-done:
			if err != nil || len(got.Jobs) != 1 || got.Jobs[0].State != contract.StateCancelled || got.Jobs[0].Revision <= req.After[job.ID] {
				t.Fatalf("wrong revision after wake: %+v %v", got, err)
			}
		default:
			t.Fatal("committed revision failed to wake wait")
		}
		if _, err := drive(v, func() (contract.WaitReply, error) { return stale.Wait(ctx, req) }); !errors.Is(err, shared.ErrUnavailable) {
			t.Fatalf("wait accepted mismatched image: %v", err)
		}
	})
}

func TestLeaderWaitTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := newEnv(t)
		job := e.submit(spec("live"))
		e.q.wg.Wait()
		v := newVoters(t, e)
		l := v.open(e.cfg)
		req := contract.WaitRequest{IDs: []string{job.ID}, After: map[string]uint64{job.ID: l.q.jobs[job.ID].Revision}, Seconds: 1}
		done := make(chan error, 1)
		go func() { _, err := l.Wait(t.Context(), req); done <- err }()
		v.drain()
		e.clock.Advance(time.Second)
		synctest.Wait()
		if len(done) != 0 || len(v.wire) == 0 {
			t.Fatal("timeout bypassed final quorum read")
		}
		v.drain()
		if err := <-done; err != nil {
			t.Fatal(err)
		}
	})
}

func TestLeaderEvents(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := newEnv(t)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		job := e.submit(spec("first"))
		for range 20 {
			e.submit(spec("another"))
		}
		e.q.wg.Wait()
		v := newVoters(t, e)
		l, stale := v.open(e.cfg), v.open(e.cfg)
		base, _ := quorumRead(v, "EventSequence", func() (uint64, error) { return l.EventSequence(), nil })
		if base == 0 || base != e.q.EventSequence() {
			t.Fatalf("unexpected cursor %d", base)
		}
		stream, err := quorumRead(v, "Events", func() (<-chan contract.Event, error) { return l.Events(ctx, 0) })
		if err != nil {
			t.Fatal(err)
		}
		// Keep the reader blocked through an entire write, then cross
		// several pages and the original snapshot boundary.
		cancelJob := func() (contract.Cancellation, error) {
			return l.Cancel(WithOperationID(ctx, "cancel"), job.ID)
		}
		if _, err := drive(v, cancelJob); err != nil {
			t.Fatal(err)
		}
		commits, err := e.q.db.Changes(0, 1000)
		if err != nil {
			t.Fatal(err)
		}
		for _, c := range commits {
			for _, want := range events(c) {
				if got := v.nextEvent(stream); got != want {
					t.Fatalf("event differs from standalone: %+v, want %+v", got, want)
				}
			}
		}
		if got := v.nextEvent(stream); got.Seq != base+1 || got.Job != job.ID || got.State != contract.StateCancelled {
			t.Fatalf("missed concurrent commit: %+v", got)
		}
		if _, err := drive(v, cancelJob); err != nil {
			t.Fatal(err)
		}
		if _, err := drive(v, func() (<-chan contract.Event, error) { return stale.Events(ctx, base) }); !errors.Is(err, shared.ErrUnavailable) {
			t.Fatalf("events accepted mismatched image: %v", err)
		}
		if seq, _ := drive(v, func() (uint64, error) { return stale.EventSequence(), nil }); seq != 0 {
			t.Fatalf("stale cursor skipped retained changes: %d", seq)
		}
		// Prune all history. The open stream and a new subscriber must
		// still see the next publication exactly once.
		v.drain()
		wake := l.changed
		if n, err := drive(v, func() (int64, error) {
			return (leaderPruner{l, ctx}).Prune(t0.Add(time.Hour), 1000)
		}); err != nil || n == 0 {
			t.Fatalf("prune: %d %v", n, err)
		}
		select {
		case <-wake:
		default:
			t.Fatal("pruning failed to wake a caught-up reader")
		}
		fresh, err := drive(v, func() (<-chan contract.Event, error) { return l.Events(ctx, 0) })
		if err != nil {
			t.Fatal(err)
		}
		j, err := drive(v, func() (contract.Job, error) {
			return l.Submit(WithOperationID(ctx, "submit"), contract.SubmitRequest{Spec: spec("next")})
		})
		if err != nil {
			t.Fatal(err)
		}
		got := v.nextEvent(stream)
		if got.Job != j.ID || got.Seq != l.applied {
			t.Fatalf("wrong live event: %+v", got)
		}
		select {
		case event := <-fresh:
			if event != got {
				t.Fatalf("different live event after pruning: %+v", event)
			}
		default:
			t.Fatal("no live event after pruning")
		}
		cancel()
		synctest.Wait()
		if _, open := <-stream; open {
			t.Fatal("stream survived cancellation")
		}
	})
}

func TestLeaderSubscriptionEnds(t *testing.T) {
	for _, reason := range []string{"election", "withdrawal"} {
		t.Run(reason, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				e := newEnv(t)
				job := e.submit(spec("live"))
				e.q.wg.Wait()
				// Inclusive resume at this last, eventless commit must idle.
				if err := e.q.SetSetting(t.Context(), "cursor", []byte("1")); err != nil {
					t.Fatal(err)
				}
				v := newVoters(t, e)
				l := v.open(e.cfg)
				wait := make(chan error, 1)
				revision := l.q.jobs[job.ID].Revision
				go func() {
					_, err := l.Wait(t.Context(), contract.WaitRequest{IDs: []string{job.ID}, After: map[string]uint64{job.ID: revision}, Seconds: 60})
					wait <- err
				}()
				v.drain()
				var streams []<-chan contract.Event
				for _, after := range []uint64{0, l.applied} {
					stream, err := drive(v, func() (<-chan contract.Event, error) { return l.Events(t.Context(), after) })
					if err != nil {
						t.Fatal(err)
					}
					streams = append(streams, stream)
				}
				want := shared.ErrUnavailable
				if reason == "election" {
					v.failover(e.cfg)
				} else {
					want = shared.ErrWithdrawn
					if err := l.driver.Close(); err != nil {
						t.Fatal(err)
					}
				}
				synctest.Wait()
				if err := l.EventStreamError(); !errors.Is(err, want) {
					t.Fatalf("lost subscription cause: %v, want %v", err, want)
				}
				for _, stream := range streams {
					select {
					case _, ok := <-stream:
						if ok {
							t.Fatal("blocked reader outlived leadership")
						}
					default:
						t.Fatal("idle reader outlived leadership")
					}
				}
				select {
				case err := <-wait:
					if !errors.Is(err, want) {
						t.Fatalf("wait ended with %v, want %v", err, want)
					}
				default:
					t.Fatal("wait outlived leadership")
				}
			})
		})
	}
}

func (v *voters) nextEvent(stream <-chan contract.Event) contract.Event {
	v.t.Helper()
	v.drain()
	select {
	case event, ok := <-stream:
		if !ok {
			v.t.Fatal("stream closed during catch-up")
		}
		return event
	default:
		v.t.Fatal("missing committed event")
		return contract.Event{}
	}
}

func TestLeaderEventsRetry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := newEnv(t)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		job := e.submit(spec("before"))
		e.q.wg.Wait()
		v := newVoters(t, e)
		l := v.open(e.cfg)
		stream, err := drive(v, func() (<-chan contract.Event, error) { return l.Events(ctx, 0) })
		if err != nil {
			t.Fatal(err)
		}
		// Block delivery of the first page while the second commits.
		if _, err := drive(v, func() (contract.Cancellation, error) {
			return l.Cancel(WithOperationID(ctx, "cancel"), job.ID)
		}); err != nil {
			t.Fatal(err)
		}
		if first := v.nextEvent(stream); first.Job != job.ID || first.State != contract.StateQueued {
			t.Fatalf("first event: %+v", first)
		}

		// Let followers receive the next ReadIndex but hold their replies
		// until its deadline. The term itself remains healthy.
		synctest.Wait()
		var acks []peerFrame
		for len(v.wire) != 0 {
			frame := <-v.wire
			var msg pb.Message
			if err := msg.Unmarshal(frame.data); err != nil {
				t.Fatal(err)
			}
			if msg.Type == pb.MsgHeartbeatResp && len(msg.Context) != 0 {
				acks = append(acks, frame)
			} else {
				v.deliver(frame)
			}
		}
		if len(acks) == 0 {
			t.Fatal("no page read acknowledgement to withhold")
		}
		e.clock.Advance(4 * time.Second)
		if err := l.driver.Tick(); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		for _, frame := range acks {
			v.deliver(frame)
		}
		v.drain()
		select {
		case event, open := <-stream:
			t.Fatalf("expired page ended or advanced subscription: %+v open=%t", event, open)
		default:
		}
		e.clock.Advance(eventRetry)
		synctest.Wait()
		if len(v.wire) == 0 || l.driver.LeaderTerm() != l.term {
			t.Fatal("missing fresh page read in the same term")
		}
		if got := v.nextEvent(stream); got.Job != job.ID || got.State != contract.StateCancelled || got.Seq != l.applied {
			t.Fatalf("retry lost the completed cursor: %+v", got)
		}
	})
}

func TestLeaderEventsResumeSiblings(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := newEnv(t)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		if err := e.q.SetReceiver(ctx, "p", "created", contract.Receiver{Event: contract.EventSubmitted, URL: "https://example.invalid"}); err != nil {
			t.Fatal(err)
		}
		v := newVoters(t, e)
		l := v.open(e.cfg)
		job, err := drive(v, func() (contract.Job, error) {
			return l.Submit(WithOperationID(ctx, "create"), contract.SubmitRequest{Spec: spec("siblings")})
		})
		if err != nil {
			t.Fatal(err)
		}
		stream, err := drive(v, func() (<-chan contract.Event, error) { return l.Events(ctx, 0) })
		if err != nil {
			t.Fatal(err)
		}
		if setup := v.nextEvent(stream); setup.Kind != "receiver" {
			t.Fatalf("missing receiver: %+v", setup)
		}
		first := v.nextEvent(stream)
		if first.Kind != "job" || first.Job != job.ID || first.Index != 0 || first.Seq != l.applied {
			t.Fatalf("first sibling: %+v", first)
		}
		next := v.failover(e.cfg)
		if _, open := <-stream; open {
			t.Fatal("old stream delivered a sibling after election")
		}
		resumed, err := drive(v, func() (<-chan contract.Event, error) { return next.Events(ctx, first.Seq) })
		if err != nil {
			t.Fatal(err)
		}
		if replay := v.nextEvent(resumed); replay != first {
			t.Fatalf("unstable replay key: %+v, want %+v", replay, first)
		}
		if sibling := v.nextEvent(resumed); sibling.Kind != "submission" || sibling.Seq != first.Seq || sibling.Index != 1 {
			t.Fatalf("lost sibling or duplicate key: %+v", sibling)
		}
	})
}
