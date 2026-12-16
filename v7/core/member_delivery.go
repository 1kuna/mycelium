package core

import (
	"bytes"
	"context"

	"encoding/json"
	"errors"
	"io"
	"math"
	"strconv"
	"strings"
	"sync"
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

// A proposal is private to one caller. The returned writer uses its read
// set to validate the prepared edits against the admitted generation.
type proposalKey struct{}
type proposal struct {
	base  paged.Root
	input command.Input
	value any
	plan  *planExecution
	guard *planGuard
	clock contract.Clock
}

func (e *executor) propose(ctx context.Context, in command.Input, f command.Facts, term uint64) (context.Context, error) {
	a := &adminCommand{op: in.Op, event: in.Event, importedRecipes: e.importedRecipes}
	var base paged.Root
	var guard *planGuard
	var err error
	switch in.Op {
	case command.Plan, command.Tick, command.HealthPass, command.CondemnFiles:
		// Select the root from the pin itself. A check-in can publish
		// between reader admission and acquiring that pin.
		err = e.data.ReadTick(ctx, func(v *paged.View) error {
			base = v.Root()
			f.Term, f.Sequence = term, base.Sequence
			f.BaseIndex, f.BaseTerm, f.BaseRoot, f.Index = base.Index, base.Term, base.Digest, base.Index+1
			if err := e.preparePlan(v, a, f, nil, true); err != nil {
				return err
			}
			if in.Op == command.Plan || in.Op == command.Tick {
				guard, err = preparePlanGuard(v, a)
			}
			return err
		})
	case command.Prune:
		base = e.data.Current()
		err = a.preparePrune(ctx, e, base)
		if errors.Is(err, paged.ErrBase) && e.data.Current() != base {
			return ctx, nil
		}
	default:
		return ctx, nil
	}
	if err != nil {
		return ctx, err
	}
	return context.WithValue(ctx, proposalKey{}, proposal{base: base, input: in, value: a.value, plan: a.planning, guard: guard}), nil
}

func (e *executor) proposeReplicas(ctx context.Context, in command.Input, src *io.SectionReader, f command.Facts, term uint64, clock contract.Clock) (context.Context, error) {
	data := &adminInput{in: in}
	if err := in.WriteSegment(io.Discard, io.TeeReader(io.NewSectionReader(src, 0, src.Size()), data)); err != nil {
		return ctx, err
	}
	body, err := in.Field(src, command.Body)
	if err != nil {
		return ctx, err
	}
	a, err := decodeAdmin(ctx, in, data.raw, body)
	if err != nil {
		return ctx, err
	}
	defer a.close()
	p := proposal{input: in, clock: clock}
	err = e.data.ReadTick(ctx, func(v *paged.View) error {
		p.base = v.Root()
		f.Term, f.Sequence = term, p.base.Sequence
		f.BaseIndex, f.BaseTerm, f.BaseRoot, f.Index = p.base.Index, p.base.Term, p.base.Digest, p.base.Index+1
		if err := a.value.(*submissionInput).bindRegistration(v); err != nil {
			return err
		}
		if err := e.preparePlan(v, a, f, nil, true); err != nil {
			return err
		}
		p.plan = a.planning
		p.guard, err = preparePlanGuard(v, a)
		return err
	})
	return context.WithValue(ctx, proposalKey{}, p), err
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
		if err != nil {
			return shared.Candidate{}, err
		}
		if p, ok := prepared.Value(proposalKey{}).(proposal); ok {
			p.clock = m.clock
			prepared = context.WithValue(prepared, proposalKey{}, p)
		}
		c, _, err := m.Decide(prepared, term, in, io.NewSectionReader(bytes.NewReader(nil), 0, 0), f, true, fence)
		if !errors.Is(err, errPlanChanged) || ctx.Err() != nil {
			return c, err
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

// The indexes contain only facts from the pinned generation. Time windows,
// receiver changes, retry deadlines and term fences are evaluated on every pass.
// Only delivery readers take this lock.
type deliveryIndex struct {
	imported     sync.Map // immutable seed digest -> compact report JSON
	pending      indexedRows[int64]
	replacements indexedRows[replacement]
}

type replacement struct {
	id       string
	finished *time.Time // nil while live
}

// indexedRows shares immutable selection results between readers of the
// same table. A changed group is rebuilt from the caller's pinned generation.
type indexedRows[T any] struct {
	mu sync.Mutex
	rowGroup[T]
	groups map[int64]rowGroup[T]
}

type rowGroup[T any] struct {
	stamp [2][32]byte
	rows  []T
}

// Imported job control rows can live in JobSpec under the same encoded
// row number. References from control to the original spec are immutable.
func rowStamp(v *paged.View, table string, lo, hi int64) ([2][32]byte, bool, error) {
	first := store.Column(table, lo, "data")
	first.Ordinal = 0
	last := store.AfterRow(table, hi)
	var stamp [2][32]byte
	var indexed bool
	var err error
	stamp[0], indexed, err = v.RangeDigest(first, last)
	if err == nil && indexed && table == store.Jobs {
		stamp[1], _, err = v.RangeDigest(paged.Key{Space: paged.JobSpec, Owner: first.Seq}, paged.Key{Space: paged.JobSpec, Owner: last.Seq, Seq: math.MaxUint64, Ordinal: math.MaxUint64})
	}
	return stamp, indexed, err
}

// Recheck only changed groups when a job changes or a receiver acknowledges
// delivery. Seek to the next occupied group to handle sparse row numbers.
func (idx *indexedRows[T]) read(v *paged.View, table string, selectRow func(*paged.View, int64) (T, bool, error)) ([]T, error) {
	stamp, indexed, err := rowStamp(v, table, math.MinInt64, math.MaxInt64)
	if err != nil {
		return nil, err
	}
	idx.mu.Lock()
	defer idx.mu.Unlock()
	if indexed && stamp == idx.stamp {
		return idx.rows, nil
	}
	groups := map[int64]rowGroup[T]{}
	var rows []T
	var after paged.Key
	for {
		row, more, err := store.NextRow(v, table, after)
		if err != nil {
			return nil, err
		}
		if !more {
			break
		}
		start := row &^ 63
		end := start + 63
		after = store.AfterRow(table, end)
		part, _, err := rowStamp(v, table, start, end)
		if err != nil {
			return nil, err
		}
		group, ok := idx.groups[start]
		if !indexed || !ok || group.stamp != part {
			group = rowGroup[T]{stamp: part}
			for more && row <= end {
				item, keep, err := selectRow(v, row)
				if err != nil {
					return nil, err
				}
				if keep {
					group.rows = append(group.rows, item)
				}
				row, more, err = store.NextRow(v, table, store.AfterRow(table, row))
				if err != nil {
					return nil, err
				}
			}
		}
		groups[start] = group
		rows = append(rows, group.rows...)
	}
	if indexed {
		idx.groups, idx.stamp, idx.rows = groups, stamp, rows
	}
	return rows, nil
}

func pendingCompletion(v *paged.View, row int64) (int64, bool, error) {
	var outcome contract.WebhookOutcome
	err := readJSON(v, store.Column(store.CompletionDeliveries, row, "data"), &outcome)
	return row, !outcome.Delivered, err
}

// The immutable worker copy omits file dictionaries. Cache only report
// fields by digest and decode a fresh copy for pointers escaping to callers.
type deliveryReport struct {
	Checkpoint     *store.Checkpoint  `json:"checkpoint,omitempty"`
	Pause          *contract.JobPause `json:"pause,omitempty"`
	PauseRevision  uint64             `json:"pause_revision,omitempty"`
	Reason         string
	NeedsYou       string               `json:"needs_you"`
	Diagnostic     string               `json:"diagnostic_code"`
	LastHold       *contract.Hold       `json:"last_hold"`
	PieceHolds     []contract.PieceHold `json:"piece_holds"`
	StartBuildWait *store.BuildWait     `json:"start_build_wait"`
	Spec           struct {
		Logs            string     `json:"logs"`
		Supersedes      string     `json:"supersedes"`
		Deadline        *time.Time `json:"deadline"`
		ExpectedMinutes float64    `json:"expected_minutes"`
	}
}

func (idx *deliveryIndex) report(v *paged.View, j *pagedJob) (deliveryReport, error) {
	var report deliveryReport
	key := paged.Key{Space: paged.JobSpec, Owner: j.SpecRef}
	if j.SpecRef == 0 {
		report.Spec.Logs, report.Spec.Supersedes = j.Spec.Logs, j.Spec.Supersedes
		report.Spec.Deadline, report.Spec.ExpectedMinutes = j.Spec.Deadline, j.Spec.ExpectedMinutes
		return report, nil
	}
	if j.SpecRef < 1<<63 {
		err := readJSON(v, key, &report.Spec)
		return report, err
	}
	key.Seq = 2
	found, err := v.Seek(key)
	if err == io.EOF || err == nil && found.Key != key {
		err = paged.ErrMissing
	}
	if err != nil {
		return report, err
	}
	if raw, ok := idx.imported.Load(found.Digest); ok {
		err = json.Unmarshal(raw.([]byte), &report)
	} else if err = readJSON(v, key, &report); err == nil {
		var raw []byte
		raw, err = json.Marshal(report)
		if err == nil {
			idx.imported.Store(found.Digest, raw)
		}
	}
	return report, err
}

func (idx *deliveryIndex) replacementJob(v *paged.View, row int64) (replacement, bool, error) {
	key, err := store.LiveJobData(v, row)
	if err != nil {
		return replacement{}, false, err
	}
	var j pagedJob
	if err := readJSON(v, key, &j); err != nil {
		return replacement{}, false, err
	}
	report, err := idx.report(v, &j)
	// Retention can remove the seed before its terminal control row.
	if errors.Is(err, paged.ErrMissing) && j.State.Terminal() {
		return replacement{}, false, nil
	}
	if err != nil || report.Spec.Supersedes == "" {
		return replacement{}, false, err
	}
	if j.State.Terminal() && j.FinishedAt == nil {
		return replacement{}, false, nil
	}
	r := replacement{id: report.Spec.Supersedes}
	if j.State.Terminal() {
		r.finished = j.FinishedAt
	}
	return r, true, nil
}

type deliveryScan struct {
	index  *deliveryIndex
	lanes  map[string]*deliveryLane
	oldest *contract.SubmissionDelivery
	failed int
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
	visit := func(v *paged.View, n int64) error {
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
				links, err := s.index.replacements.read(v, store.Jobs, s.index.replacementJob)
				if err != nil {
					return err
				}
				window := max(retention, contract.WebhookRetention)
				if countOnly {
					window = retention
				}
				cutoff := now.Add(-window)
				superseded = map[string]bool{}
				for _, link := range links {
					if link.finished == nil || !link.finished.Before(cutoff) {
						superseded[link.id] = true
					}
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
	}
	if submission {
		return planRows(v, table, visit)
	}
	pending, err := s.index.pending.read(v, table, pendingCompletion)
	if err != nil {
		return err
	}
	for _, row := range pending {
		if err := visit(v, row); err != nil {
			return err
		}
	}
	return nil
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
	scan := deliveryScan{index: &m.exec.deliveries}
	err = m.bulkRead(ctx, func(v *paged.View) error {
		q := queueView{Queue: queueImage(m.config), pin: v}
		q.clock = m.clock
		retention := q.resultRetention()
		if err := scan.scan(v, store.CompletionDeliveries, now, retention, false); err != nil {
			return err
		}
		for _, lane := range scan.lanes {
			if d := lane.head; d != nil {
				j, err := m.exec.deliveries.waitJob(v, d.id)
				if err != nil {
					return err
				}
				if j.ProjectRef != 0 {
					if err := readJSON(v, store.ProjectKey(j.ProjectRef, true), &j.Spec.Project); err != nil {
						return err
					}
				}
				j.Notify = strings.TrimPrefix(d.target, j.Spec.Project+"/")
				// The webhook carries result references for the selected head.
				// Only that payload needs its output list.
				if j.OutputRef != 0 {
					j.Outputs, err = readFileRange(v, paged.Key{Space: paged.Output, Owner: j.OutputRef})
					if err != nil {
						return err
					}
				}
				heads = append(heads, q.record(&j.Job).Completion(d.outcome, d.created.Add(min(retention, contract.WebhookRetention))))
			}
		}
		return nil
	})
	return heads, scan.nextRetry(), err
}
func (m *Member) failed(ctx context.Context, table string, now time.Time) (int, error) {
	scan := deliveryScan{index: &m.exec.deliveries}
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
