package core

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"strconv"
	"strings"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/internal/command"
	"mycelium/v7/internal/paged"
	"mycelium/v7/shared"
	"mycelium/v7/store"
)

func (m *Member) orderEvent(ctx context.Context, term uint64, event command.Event, fence func() error) error {
	_, err := m.decideEvent(ctx, term, event, fence)
	return err
}

// A proposal is private to one caller. Followers and recovery reconstruct
// the same edits from the ordered input. Any change to the base, including
// a check-in changing capacity, invalidates the entire proposal.
var errProposalChanged = errors.New("maintenance proposal superseded")

type proposalKey struct{}
type proposal struct {
	base  paged.Root
	event command.Event
	value any
	plan  *planExecution
}

func (e *executor) propose(ctx context.Context, in command.Input, f command.Facts, term uint64) (context.Context, error) {
	base := e.data.Current()
	f.Term, f.Sequence = term, base.Sequence
	f.BaseIndex, f.BaseTerm, f.BaseRoot, f.Index = base.Index, base.Term, base.Digest, base.Index+1
	a := &adminCommand{op: in.Op, event: in.Event}
	var err error
	switch in.Op {
	case command.Plan, command.Tick, command.HealthPass:
		err = e.preparePlan(ctx, base, a, f, true)
	case command.Prune:
		err = a.preparePrune(ctx, e, base)
	default:
		return ctx, nil
	}
	if errors.Is(err, paged.ErrBase) && e.data.Current() != base {
		return ctx, errProposalChanged
	}
	if err != nil {
		return ctx, err
	}
	return context.WithValue(ctx, proposalKey{}, proposal{base, in.Event, a.value, a.planning}), nil
}

func (m *Member) decideEvent(ctx context.Context, term uint64, event command.Event, fence func() error) (shared.Candidate, error) {
	in, err := event.Input()
	if err != nil {
		return shared.Candidate{}, err
	}
	for {
		f, err := m.choices(term, 0)
		if err != nil {
			return shared.Candidate{}, err
		}
		prepared, err := m.exec.propose(ctx, in, f, term)
		var c shared.Candidate
		if err == nil {
			c, _, err = m.Decide(prepared, term, in, io.NewSectionReader(bytes.NewReader(nil), 0, 0), f, true, fence)
		}
		if !errors.Is(err, errProposalChanged) {
			return c, err
		}
		if ctx.Err() != nil {
			return shared.Candidate{}, ctx.Err()
		}
	}
}

type deliveryCandidate struct {
	id, target, finished string
	created              time.Time
	outcome              contract.WebhookOutcome
	submission           contract.SubmissionDelivery
}

type deliveryLane struct {
	head  *deliveryCandidate
	retry time.Time
}

type deliveryScan struct {
	finished *finishedJobs // live and retained jobs, for supersession
	lanes    map[string]*deliveryLane
	oldest   *contract.SubmissionDelivery
	failed   int
}

func (s *deliveryScan) nextRetry() time.Time {
	var next time.Time
	for _, lane := range s.lanes {
		if lane.head == nil && !lane.retry.IsZero() && (next.IsZero() || lane.retry.Before(next)) {
			next = lane.retry
		}
	}
	return next
}

func (s *deliveryScan) consider(d *deliveryCandidate, now time.Time) {
	lane := s.lanes[d.target]
	if lane == nil {
		lane = new(deliveryLane)
		s.lanes[d.target] = lane
	}
	if due := d.outcome.RetryAt; due != nil && due.After(now) && d.outcome.Receiver == d.outcome.Fence.Receiver {
		if lane.retry.IsZero() || due.Before(lane.retry) {
			lane.retry = *due
		}
		return
	}
	old := lane.head
	// Submission ties keep the earlier row. Completion ties use the job ID.
	if old == nil || d.created.Before(old.created) || d.finished != "" && d.created.Equal(old.created) && d.id < old.id {
		lane.head = d
	}
}

func deliveryColumn(v *paged.View, table string, n int64, col string) (string, error) {
	var b bytes.Buffer
	err := store.CopyColumn(v, table, n, col, &b)
	return b.String(), err
}

func (s *deliveryScan) scan(v *paged.View, table string, now time.Time, retention time.Duration, countOnly bool) error {
	s.lanes = map[string]*deliveryLane{}
	submission := table == store.SubmissionDeliveries
	var superseded map[string]bool
	return planRows(v, table, func(v *paged.View, n int64) error {
		raw, err := deliveryColumn(v, table, n, "data")
		if err != nil {
			return err
		}
		d := new(deliveryCandidate)
		var recv contract.Receiver
		if submission {
			if err := json.Unmarshal([]byte(raw), &d.submission); err != nil {
				return err
			}
			p := d.submission.Payload
			d.id, d.target, d.created, d.outcome = p.ID, p.Project+"/"+d.submission.ReceiverName, p.SubmittedAt, d.submission.Outcome
		} else {
			if err := json.Unmarshal([]byte(raw), &d.outcome); err != nil {
				return err
			}
			if d.outcome.Delivered {
				return nil
			}
			d.finished, err = deliveryColumn(v, table, n, "finished")
			if err != nil || d.finished == "" {
				return err
			}
			d.created, err = time.Parse(time.RFC3339Nano, d.finished+"Z")
			if err != nil || !d.created.After(now.Add(-min(retention, contract.WebhookRetention))) {
				return err
			}
			d.id, err = deliveryColumn(v, table, n, "id")
			if err != nil {
				return err
			}
			d.target, err = deliveryColumn(v, table, n, "target")
			if err != nil {
				return err
			}
		}
		if _, err := pagedRow(v, store.Receivers, d.target, &recv); err != nil {
			return err
		}
		if !submission && recv.Event == contract.EventSubmitted {
			recv = contract.Receiver{}
		}
		digest := recv.Digest()
		d.outcome.Fence = contract.DeliveryFence{ID: d.id, Term: v.Root().Term, Row: uint64(n), Attempt: uint64(d.outcome.Failures) + 1, Receiver: digest, Digest: deliveryBinding(d.id, raw, d.target, d.finished, digest)}
		if submission {
			d.submission.Outcome = d.outcome
			if s.oldest == nil || d.created.Before(s.oldest.Payload.SubmittedAt) {
				s.oldest = &d.submission
			}
			if !recv.MatchesSubmission(d.submission.Payload.Class) || !now.Before(d.submission.Payload.Expires()) {
				return nil
			}
		} else {
			if superseded == nil {
				superseded = map[string]bool{}
				window := max(retention, contract.WebhookRetention)
				if countOnly {
					window = retention
				}
				if err := s.finished.recent(v, now.Add(-window).UnixNano(), func(j *store.Job) error {
					if j.Spec.Supersedes != "" && (!j.State.Terminal() || j.FinishedAt != nil && !j.FinishedAt.Before(now.Add(-window))) {
						superseded[j.Spec.Supersedes] = true
					}
					return nil
				}); err != nil {
					return err
				}
			}
			if superseded[d.id] {
				return nil
			}
			if !countOnly {
				j, err := loadControl(v, d.id)
				if err != nil {
					return err
				}
				if j.State != contract.StateSucceeded {
					for _, child := range j.Children {
						c, err := loadControl(v, child)
						if err != nil || !c.State.Terminal() {
							return err
						}
					}
				}
			}
		}
		if d.outcome.Failures > 0 {
			s.failed++
		}
		if !countOnly {
			s.consider(d, now)
		}
		return nil
	})
}

func (m *Member) SubmissionHeads(ctx context.Context, now time.Time) (heads []contract.SubmissionDelivery, oldest *contract.SubmissionDelivery, next time.Time, err error) {
	var scan deliveryScan
	err = m.bulkRead(ctx, func(v *paged.View) error { return scan.scan(v, store.SubmissionDeliveries, now, 0, false) })
	if err != nil {
		return nil, nil, time.Time{}, err
	}
	for _, lane := range scan.lanes {
		if lane.head != nil {
			heads = append(heads, lane.head.submission)
		}
	}
	return heads, scan.oldest, scan.nextRetry(), nil
}

func (m *Member) CompletionHeads(ctx context.Context, now time.Time) (heads []contract.CompletionDelivery, next time.Time, err error) {
	scan := deliveryScan{finished: &m.exec.finished}
	err = m.bulkRead(ctx, func(v *paged.View) error {
		q := queueView{Queue: queueImage(m.config), pin: v}
		q.clock = m.clock
		retention := q.resultRetention()
		if err := scan.scan(v, store.CompletionDeliveries, now, retention, false); err != nil {
			return err
		}
		for _, lane := range scan.lanes {
			if d := lane.head; d != nil {
				j, err := q.pinnedJob(d.id)
				if err != nil {
					return err
				}
				heads = append(heads, contract.CompletionDelivery{Job: q.record(j), Outcome: d.outcome, Expires: d.created.Add(min(retention, contract.WebhookRetention))})
			}
		}
		return nil
	})
	return heads, scan.nextRetry(), err
}
func (m *Member) failed(ctx context.Context, table string, now time.Time) (int, error) {
	scan := deliveryScan{finished: &m.exec.finished}
	err := m.bulkRead(ctx, func(v *paged.View) error {
		return scan.scan(v, table, now, queueImage(m.config).resultRetention(), true)
	})
	return scan.failed, err
}
func (m *Member) FailedCompletions(ctx context.Context, now time.Time) (int, error) {
	return m.failed(ctx, store.CompletionDeliveries, now)
}
func (m *Member) FailedSubmissions(ctx context.Context) (int, error) {
	return m.failed(ctx, store.SubmissionDeliveries, m.clock.Now())
}

func (m *Member) recordDelivery(ctx context.Context, op command.Op, id string, result contract.WebhookOutcome) error {
	f := result.Fence
	if id == "" || id != f.ID {
		return command.ErrConflict
	}
	e := command.Event{Op: op, Ordinal: f.Row, Attempt: f.Attempt, Digest: f.Digest}
	switch result.Error {
	case "":
		if !result.Settled() {
			return command.ErrFormat
		}
		e.Success = 1
	case "receiver_not_registered":
		e.Phase = 1
	case "receiver_unreachable":
		e.Phase = 2
	case "webhook_payload_invalid":
		e.Phase = 3
	case "receiver_destination_denied":
		e.Phase = 4
	default:
		status, err := strconv.ParseUint(strings.TrimPrefix(result.Error, "receiver_http_"), 10, 64)
		if err != nil || status < 100 || status > 999 {
			return command.ErrFormat
		}
		e.Phase = status
	}
	return m.orderEvent(ctx, f.Term, e, nil)
}
func (m *Member) RecordCompletionDelivery(ctx context.Context, id string, r contract.WebhookOutcome) error {
	return m.recordDelivery(ctx, command.RecordCompletionDelivery, id, r)
}
func (m *Member) RecordSubmissionDelivery(ctx context.Context, id string, r contract.WebhookOutcome) error {
	return m.recordDelivery(ctx, command.RecordSubmissionDelivery, id, r)
}

// DeliverHealth orders the reconciliation once, then records one outcome
// per attempted hook. The network call holds no pin or queue lock.
func (m *Member) DeliverHealth(ctx context.Context, send func(context.Context, contract.HealthDelivery) error) (time.Time, error) {
	term := m.LeaderTerm()
	if err := m.orderEvent(ctx, term, command.Event{Op: command.HealthPass}, nil); err != nil {
		return time.Time{}, err
	}
	for {
		if _, err := m.Barrier(ctx, term); err != nil {
			return time.Time{}, err
		}
		rec, event, err := m.exec.nextHealth(ctx, m.clock.Now())
		if err != nil {
			return time.Time{}, err
		}
		if rec.ID == "" {
			break
		}
		if send(ctx, rec) == nil {
			event.Success = 1
		}
		if err := m.orderEvent(ctx, term, event, nil); err != nil {
			return time.Time{}, err
		}
	}
	var next time.Time
	err := m.read(ctx, func(v *paged.View) error {
		return eachHealth(v, func(row healthRow) error {
			if !row.Due.IsZero() && (next.IsZero() || row.Due.Before(next)) {
				next = row.Due
			}
			return nil
		})
	})
	return next, err
}
