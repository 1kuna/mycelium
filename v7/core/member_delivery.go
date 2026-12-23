package core

import (
	"bytes"
	"context"

	"encoding/json"
	"errors"
	"io"
	"math"
	"strings"
	"sync"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/internal/command"
	"mycelium/v7/internal/paged"
	"mycelium/v7/store"
)

func (m *Member) orderEvent(ctx context.Context, term uint64, event command.Event, fence func() error) error {
	return m.decideEvent(ctx, term, event, fence, nil)
}

type preparedPrune struct {
	base  paged.Root
	value any
}

func prunePreparation(ctx context.Context, base paged.Root) (any, error) {
	p, _ := ctx.Value(preparedPrune{}).(preparedPrune)
	if p.value == nil || p.base == base {
		return p.value, nil
	}
	if expiry, ok := p.value.(*jobExpiry); ok {
		return nil, expiryScanMoved{expiry.next}
	}
	return nil, errExpiryBaseMoved
}

func (m *Member) decideEvent(ctx context.Context, term uint64, event command.Event, fence func() error, result *pruneResult) error {
	in, err := event.Input()
	if err != nil {
		return err
	}
	if result != nil {
		ctx = context.WithValue(ctx, pruneReplyKey{}, result)
	}
	f, err := m.choices(term, 0)
	if err != nil {
		return err
	}
	background := event.Op != command.Tick && event.Op != command.Plan && event.Op != command.LoseMachine
	c, _, err := m.Decide(ctx, term, in, io.NewSectionReader(bytes.NewReader(nil), 0, 0), f, background, fence)
	if err != nil || result == nil {
		return err
	}
	if c.Result != nil {
		return json.Unmarshal(c.Result, result)
	}
	var receipt decisionReceipt
	if err := m.read(ctx, func(v *paged.View) error { return readJSON(v, c.Receipt, &receipt) }); err != nil {
		return err
	}
	return json.Unmarshal(receipt.Result, result)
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
		Name            string     `json:"name"`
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
	failed contract.WebhookRetries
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

// reader resolves each candidate before retry scheduling and lane selection.
// Offline validation uses the same reader with a different consumer.
func (s *deliveryScan) reader(table string, now time.Time, retention time.Duration, countOnly bool, accept func(*deliveryCandidate)) func(*paged.View, int64) error {
	submission := table == store.SubmissionDeliveries
	var superseded map[string]bool
	return func(v *paged.View, n int64) error {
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
			if !recv.MatchesSubmission(d.submission.Payload.Class) || expiredSubmission(d.submission, now) {
				return nil
			}
		} else {
			if superseded == nil {
				links, err := s.index.replacements.read(v, store.Jobs, s.index.replacementJob)
				if err != nil {
					return err
				}
				cutoff := now.Add(-max(retention, contract.WebhookRetention))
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
		if countOnly && d.outcome.Failures > 0 {
			s.failed.Add(d.outcome.Error, 1)
		}
		if !countOnly {
			accept(d)
		}
		return nil
	}
}

func (s *deliveryScan) scan(v *paged.View, table string, now time.Time, retention time.Duration, countOnly bool) error {
	s.lanes = map[string]*deliveryLane{}
	visit := s.reader(table, now, retention, countOnly, func(d *deliveryCandidate) {
		s.consider(d, now)
	})
	if table == store.SubmissionDeliveries {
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
				head, err := m.exec.deliveries.completion(v, q, d, retention)
				if err != nil {
					return err
				}
				heads = append(heads, head)
			}
		}
		return nil
	})
	return heads, scan.nextRetry(), err
}

func (idx *deliveryIndex) completion(v *paged.View, q queueView, d *deliveryCandidate, retention time.Duration) (contract.CompletionDelivery, error) {
	j, err := idx.waitJob(v, d.id)
	if err != nil {
		return contract.CompletionDelivery{}, err
	}
	if j.ProjectRef != 0 {
		if err := readJSON(v, store.ProjectKey(j.ProjectRef, true), &j.Spec.Project); err != nil {
			return contract.CompletionDelivery{}, err
		}
	}
	j.Notify = strings.TrimPrefix(d.target, j.Spec.Project+"/")
	// The webhook carries result references for the selected head.
	// Only that payload needs its output list.
	if j.OutputRef != 0 {
		j.Outputs, err = readFileRange(v, paged.Key{Space: paged.Output, Owner: j.OutputRef})
		if err != nil {
			return contract.CompletionDelivery{}, err
		}
	}
	job := q.record(&j.Job)
	if job.Next == "" && q.checkDiagnostics(&j.Job) {
		ref := contract.AttemptRef{Job: j.ID, Attempt: j.Attempt}
		a, ok, err := readAttemptControl(v, ref)
		if err != nil {
			return contract.CompletionDelivery{}, err
		}
		if ok && (a.KeptFiles != 0 || len(a.Kept) > 0) {
			job.Next = ref.KeptFileAction()
		}
	}
	return job.Completion(d.outcome, d.created.Add(min(retention, contract.WebhookRetention))), nil
}
func (m *Member) failed(ctx context.Context, table string, now time.Time) (contract.WebhookRetries, error) {
	scan := deliveryScan{index: &m.exec.deliveries}
	err := m.bulkRead(ctx, func(v *paged.View) error {
		return scan.scan(v, table, now, queueImage(m.config).resultRetention(), true)
	})
	return scan.failed, err
}
func (m *Member) FailedCompletions(ctx context.Context, now time.Time) (contract.WebhookRetries, error) {
	return m.failed(ctx, store.CompletionDeliveries, now)
}
func (m *Member) FailedSubmissions(ctx context.Context) (contract.WebhookRetries, error) {
	return m.failed(ctx, store.SubmissionDeliveries, m.clock.Now())
}

func (m *Member) recordDelivery(ctx context.Context, op command.Op, id string, result contract.WebhookOutcome) error {
	f := result.Fence
	if id == "" || id != f.ID {
		return command.ErrConflict
	}
	e := command.Event{Op: op, Ordinal: f.Row, Attempt: f.Attempt, Digest: f.Digest}
	if result.Error == "" {
		if !result.Settled() {
			return command.ErrFormat
		}
		e.Success = 1
	} else {
		e.Phase = contract.DeliveryPhase(result.Error)
		if e.Phase == 0 {
			return command.ErrFormat
		}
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
	// Warm the disposable selection on a bulk reader before acquiring the
	// decision writer. Replay can build it directly from its own base.
	if err := m.exec.data.Read(ctx, func(v *paged.View) error {
		return m.exec.health.Each(v, func(paged.Key) error { return nil })
	}); err != nil {
		return time.Time{}, err
	}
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
		return m.exec.eachHealth(v, func(row healthRow) error {
			if !row.Due.IsZero() && (next.IsZero() || row.Due.Before(next)) {
				next = row.Due
			}
			return nil
		})
	})
	return next, err
}
