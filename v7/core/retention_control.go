package core

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/internal/paged"
	"mycelium/v7/store"
)

// The writer owns this part of the control image. Prepare the changed facts
// from the sealed root and install them only after publication succeeds.
type retentionControl struct {
	reports    deliveryIndex // converted specs, warmed off the writer
	jobs       map[int64]retentionJob
	byID       map[string]int64
	children   map[string]int
	named      map[string]int
	attempts   map[int64]retentionAttempt
	byJob      map[string]map[int64]retentionAttempt
	deliveries map[int64]retentionDelivery
	completion map[string]map[int64]retentionDelivery
}

type retentionJob struct {
	job      *pagedJob
	links    store.JobLinks
	history  error
	invalid  error
	imported bool
	live     bool
}

type retentionAttempt struct {
	id        string
	number    int
	safeAfter time.Time
	blocked   bool
	err       error
}

type retentionDelivery struct {
	id       string
	finished time.Time
	err      error
}

func newRetentionControl() *retentionControl {
	return &retentionControl{
		jobs: make(map[int64]retentionJob), byID: make(map[string]int64), children: make(map[string]int), named: make(map[string]int),
		attempts: make(map[int64]retentionAttempt), byJob: make(map[string]map[int64]retentionAttempt),
		deliveries: make(map[int64]retentionDelivery), completion: make(map[string]map[int64]retentionDelivery),
	}
}

func readRetentionJob(v *paged.View, row int64, reports *deliveryIndex) (retentionJob, error) {
	visible, err := store.VisibleJobRow(v, row)
	if err != nil || !visible {
		return retentionJob{}, err
	}
	id, err := deliveryColumn(v, store.Jobs, row, "id")
	if errors.Is(err, paged.ErrMissing) {
		return retentionJob{}, nil
	}
	if err != nil {
		return retentionJob{}, err
	}
	key, err := store.LiveJobData(v, row)
	if err != nil {
		return retentionJob{}, err
	}
	j := new(pagedJob)
	fact := retentionJob{job: j}
	err = readJSON(v, key, j)
	if err != nil {
		var syntax *json.SyntaxError
		var shape *json.UnmarshalTypeError
		if !errors.Is(err, paged.ErrMissing) && !errors.Is(err, paged.ErrCorrupt) &&
			!errors.As(err, &syntax) && !errors.As(err, &shape) {
			return retentionJob{}, err
		}
		fact.invalid = uncertainExpiry{fmt.Sprintf("unreadable job control: %v", err)}
		j.Job = store.Job{ID: id}
		liveKey := store.Column(store.Jobs, row, "live")
		live, err := v.Seek(liveKey)
		if err != nil && err != io.EOF {
			return retentionJob{}, err
		}
		fact.live = live.Key == liveKey && live.Digest == liveJobDigest
	} else {
		if j.ID != id {
			fact.invalid = uncertainExpiry{"control and lookup identities disagree"}
			j.ID = id
		}
		fact.live = !j.State.Terminal()
		fact.imported = j.SpecRef == store.Column(store.Jobs, row, "data").Seq
	}
	if fact.live {
		fact.links, err = readLinks(v, row)
		if errors.Is(err, paged.ErrMissing) && fact.invalid == nil {
			report, err := reports.report(v, j)
			if err != nil {
				return fact, err
			}
			fact.links = store.References((*store.PagedJob)(j), report.Spec.Supersedes)
			return fact, nil
		}
		return fact, err
	}
	if fact.invalid != nil {
		return fact, nil
	}
	if fact.imported {
		fact.history = expiryHistory(v, j, row, nil)
	} else {
		fact.history = nativeExpiryHistory(v, j, row)
	}
	return fact, nil
}

func readRetentionAttempt(v *paged.View, row int64) (retentionAttempt, error) {
	job, err := deliveryColumn(v, store.Attempts, row, "job")
	if errors.Is(err, paged.ErrMissing) {
		return retentionAttempt{}, nil
	}
	if err != nil {
		return retentionAttempt{}, err
	}
	fact := retentionAttempt{id: job}
	a, err := attemptRow(v, row)
	if err != nil || a.Ref.Job != job || a.Ref.Attempt <= 0 {
		fact.err = errors.Join(err, uncertainExpiry{"invalid attempt identity"})
		return fact, nil
	}
	fact.number, fact.blocked = a.Ref.Attempt, a.Live()
	if a.EndedAt != nil {
		fact.safeAfter = *a.EndedAt
	}
	if a.KeptRef != 0 && a.Deletion == nil {
		a.Deletion, fact.err = store.SeedAttemptDeletion(v, row)
	}
	if a.Deletion != nil {
		fact.blocked = fact.blocked || a.Deletion.At.IsZero()
		if fact.safeAfter.IsZero() || a.Deletion.At.After(fact.safeAfter) {
			fact.safeAfter = a.Deletion.At
		}
	}
	return fact, nil
}

func readRetentionDelivery(v *paged.View, row int64) (retentionDelivery, error) {
	id, err := deliveryColumn(v, store.CompletionDeliveries, row, "id")
	if errors.Is(err, paged.ErrMissing) {
		return retentionDelivery{}, nil
	}
	if err != nil {
		return retentionDelivery{}, err
	}
	at, err := completionFinished(v, row)
	return retentionDelivery{id: id, finished: at, err: err}, nil
}

func (p *retentionControl) setJob(row int64, fact retentionJob) {
	if old := p.jobs[row]; old.job != nil {
		delete(p.byID, old.job.ID)
		if parent := old.job.Parent; parent != "" {
			if p.children[parent]--; p.children[parent] == 0 {
				delete(p.children, parent)
			}
		}
		if old.live {
			for _, key := range old.links {
				k := string(key[:])
				if p.named[k]--; p.named[k] == 0 {
					delete(p.named, k)
				}
			}
		}
	}
	if fact.job == nil {
		if old := p.jobs[row]; old.job != nil {
			for n := range p.byJob[old.job.ID] {
				p.setAttempt(n, retentionAttempt{})
			}
		}
		delete(p.jobs, row)
		return
	}
	p.jobs[row], p.byID[fact.job.ID] = fact, row
	if parent := fact.job.Parent; parent != "" {
		p.children[parent]++
	}
	if fact.live {
		for _, key := range fact.links {
			p.named[string(key[:])]++
		}
	}
}

func (p *retentionControl) setAttempt(row int64, fact retentionAttempt) {
	if old := p.attempts[row]; old.id != "" {
		delete(p.byJob[old.id], row)
		if len(p.byJob[old.id]) == 0 {
			delete(p.byJob, old.id)
		}
	}
	if fact.id == "" {
		delete(p.attempts, row)
		return
	}
	p.attempts[row] = fact
	if p.byJob[fact.id] == nil {
		p.byJob[fact.id] = make(map[int64]retentionAttempt)
	}
	p.byJob[fact.id][row] = fact
}

func (p *retentionControl) setDelivery(row int64, fact retentionDelivery) {
	if old := p.deliveries[row]; old.id != "" {
		delete(p.completion[old.id], row)
		if len(p.completion[old.id]) == 0 {
			delete(p.completion, old.id)
		}
	}
	if fact.id == "" {
		delete(p.deliveries, row)
		return
	}
	p.deliveries[row] = fact
	if p.completion[fact.id] == nil {
		p.completion[fact.id] = make(map[int64]retentionDelivery)
	}
	p.completion[fact.id][row] = fact
}

func completionChange(key paged.Key) bool {
	finished := store.Column(store.CompletionDeliveries, 0, "finished")
	return columnOf(key, store.CompletionDeliveries) ||
		key.Space == finished.Space && key.Owner == finished.Owner && key.Ordinal == finished.Ordinal
}

// Limit each bulk pin so normal writes can reclaim older generations
// while the initial image is being populated.
var retentionTables = [...]string{store.Jobs, store.Attempts, store.CompletionDeliveries}

// retentionControlAt builds an unshared image whose facts all come from v.
func retentionControlAt(v *paged.View) (*retentionControl, error) {
	p := newRetentionControl()
	for _, table := range retentionTables {
		if err := planRows(v, table, func(v *paged.View, row int64) error {
			return p.loadRow(v, table, row)
		}); err != nil {
			return nil, err
		}
	}
	return p, nil
}

func (e *executor) loadRetentionControl(ctx context.Context) (*retentionControl, error) {
	const rowsPerPin = 128
	p := newRetentionControl()
	for _, table := range retentionTables {
		var after paged.Key
		for done := false; !done; {
			if err := e.data.Read(ctx, func(v *paged.View) error {
				for range rowsPerPin {
					row, more, err := store.NextRow(v, table, after)
					if err != nil || !more {
						done = !more
						return err
					}
					after = store.AfterRow(table, row)
					if err := p.loadRow(v, table, row); err != nil {
						return err
					}
				}
				return nil
			}); err != nil {
				return nil, err
			}
		}
	}
	return p, nil
}

func (p *retentionControl) loadRow(v *paged.View, table string, row int64) error {
	switch table {
	case store.Jobs:
		fact, err := readRetentionJob(v, row, &p.reports)
		p.setJob(row, fact)
		return err
	case store.Attempts:
		fact, err := readRetentionAttempt(v, row)
		if p.byID[fact.id] != 0 {
			p.setAttempt(row, fact)
		}
		return err
	default:
		fact, err := readRetentionDelivery(v, row)
		p.setDelivery(row, fact)
		return err
	}
}

func (p *retentionControl) changes(v *paged.View, keys []paged.Key) (func(), error) {
	jobs := map[int64]bool{}
	attempts := map[int64]bool{}
	deliveries := map[int64]bool{}
	var detached []int64
	for _, key := range keys {
		switch {
		case columnOf(key, store.Jobs), key.Space == paged.JobSpec && key.Seq == 1 && key.Ordinal == 0:
			row := liveJobRow(key)
			if _, seen := p.jobs[row]; seen || key.Space == paged.Column {
				jobs[row] = true
			}
		case columnOf(key, store.Attempts):
			attempts[store.RowNumber(key)] = true
		case key.Space == paged.Attempt && key.Seq == 0 && key.Ordinal == 0:
			key.Seq = key.Owner
			attempts[store.RowNumber(key)] = true
		case completionChange(key):
			deliveries[store.RowNumber(key)] = true
		case possibleHistoryEvidenceChange(key):
			var witness retentionWitness
			err := readJSON(v, key, &witness)
			if errors.Is(err, paged.ErrMissing) {
				continue
			}
			if err != nil {
				return nil, err
			}
			if healthRowKey(key) && witness == (retentionWitness{}) {
				continue
			}
			if !witness.validAt(key) {
				return nil, paged.ErrCorrupt
			}
			jobs[witness.Row] = true
		case key == store.DetachingFamily:
			rows, err := store.ReadDetachingRows(v)
			if err != nil {
				return nil, err
			}
			detached = rows.Jobs
		}
	}
	var apply []func()
	for _, row := range detached {
		if _, exists := p.jobs[row]; exists {
			apply = append(apply, func() { p.setJob(row, retentionJob{}) })
		}
		delete(jobs, row)
	}
	for row := range jobs {
		fact, err := readRetentionJob(v, row, &p.reports)
		if err != nil {
			return nil, err
		}
		apply = append(apply, func() { p.setJob(row, fact) })
	}
	for row := range attempts {
		fact, err := readRetentionAttempt(v, row)
		if err != nil {
			return nil, err
		}
		if n, exists := p.byID[fact.id]; exists {
			if _, hidden := slices.BinarySearch(detached, n); hidden {
				continue
			}
		} else if fact.id != "" {
			// New grants can accompany a new job. An existing physical row
			// without live job custody belongs to deferred cleanup.
			if _, err := store.PagedData(v, store.Jobs, fact.id); errors.Is(err, paged.ErrMissing) {
				continue
			} else if err != nil {
				return nil, err
			}
		}
		apply = append(apply, func() { p.setAttempt(row, fact) })
	}
	for row := range deliveries {
		fact, err := readRetentionDelivery(v, row)
		if err != nil {
			return nil, err
		}
		apply = append(apply, func() { p.setDelivery(row, fact) })
	}
	return func() {
		for _, update := range apply {
			update()
		}
	}, nil
}

func (p *retentionControl) expiryBlocker(row int64, parent string, cutoff time.Time, witnesses map[int64]string) (string, error) {
	fact, ok := p.jobs[row]
	if !ok {
		return "", uncertainExpiry{"missing family member"}
	}
	if fact.invalid != nil {
		return "", fact.invalid
	}
	j := fact.job
	if !j.State.Terminal() {
		return "not_terminal", nil
	}
	if j.FinishedAt == nil || j.FinishedAt.IsZero() {
		return "other", nil
	}
	if !j.FinishedAt.Before(cutoff) {
		return "finished_at_or_after_cutoff", nil
	}
	if p.named[linkDigest(j.ID)] != 0 {
		return "live_reference", nil
	}
	if j.Parent != parent {
		return "", uncertainExpiry{"family membership disagrees"}
	}
	deliveries := p.completion[j.ID]
	if len(deliveries) > 1 {
		return "", uncertainExpiry{"duplicate completion receipt"}
	}
	for _, receipt := range deliveries {
		if receipt.err != nil {
			return "", receipt.err
		}
		if receipt.finished.IsZero() || receipt.finished.After(cutoff.Add(RecordRetention-contract.WebhookRetention)) {
			return "attempts_or_receipts", nil
		}
	}
	grants := make(map[int]bool)
	for _, a := range p.byJob[j.ID] {
		if a.err != nil {
			return "", a.err
		}
		if a.blocked || !a.safeAfter.IsZero() && !a.safeAfter.Before(cutoff) {
			return "attempts_or_receipts", nil
		}
		if grants[a.number] {
			return "", uncertainExpiry{"duplicate grant identity"}
		}
		grants[a.number] = true
	}
	if fact.imported {
		if witnesses[row] == j.ID {
			return "", nil
		}
		return "", fact.history
	}
	if pipelineTask(&j.Job) {
		if len(grants) != 0 || j.Attempt != len(j.Pipeline.Attempts) {
			return "", uncertainExpiry{"logical task lease history disagrees"}
		}
		for _, lease := range j.Pipeline.Attempts {
			if lease.DeletedAt != nil {
				if !lease.DeletedAt.Before(cutoff) {
					return "attempts_or_receipts", nil
				}
				continue
			}
			for _, a := range p.byJob[lease.Replica.Job] {
				if a.number != lease.Replica.Attempt {
					continue
				}
				if a.err != nil {
					return "", a.err
				}
				if a.blocked || !a.safeAfter.Before(cutoff) {
					return "attempts_or_receipts", nil
				}
			}
		}
		return "", fact.history
	}
	high := max(j.Attempt, j.LastGranted)
	if len(grants) != high {
		return "", uncertainExpiry{fmt.Sprintf("missing grant identities: found %d, expected %d", len(grants), high)}
	}
	for n := range grants {
		if n < 1 || n > high {
			return "", uncertainExpiry{fmt.Sprintf("unexpected grant identity %d", n)}
		}
	}
	return "", fact.history
}

// Start tracking edits before taking the initial online snapshot. While it
// builds, publication records only relevant keys. Reconcile those keys
// against later pinned roots and install the image between publications.
type retentionImage struct {
	image       atomic.Pointer[retentionControl]
	mu          sync.Mutex
	root        paged.Root
	pending     map[paged.Key]bool
	publication chan struct{}
	building    chan struct{}
}

func retentionChange(key paged.Key) bool {
	return columnOf(key, store.Jobs) || columnOf(key, store.Attempts) || completionChange(key) ||
		key.Space == paged.JobSpec && key.Seq == 1 && key.Ordinal == 0 ||
		key.Space == paged.Attempt && key.Seq == 0 && key.Ordinal == 0 ||
		key == store.DetachingFamily || possibleHistoryEvidenceChange(key)
}

// Copy the selection verdict for one family. The caller reads its pinned
// rows and bindings without holding this mutex.
func (s *retentionImage) familyAt(root paged.Root, row int64, cutoff time.Time, witnesses map[int64]string) (*pagedJob, []int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	p := s.image.Load()
	if s.root != root || p == nil {
		return nil, nil, errExpiryBaseMoved
	}
	return p.candidate(row, cutoff, witnesses)
}

func (s *retentionImage) jobCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	if image := s.image.Load(); image != nil {
		return len(image.jobs)
	}
	return 0
}

func (s *retentionImage) beginPublication() (*retentionControl, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.publication = make(chan struct{})
	return s.image.Load(), s.pending != nil
}

func (s *retentionImage) endPublication(changed []paged.Key, root paged.Root, update func(), published bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if published {
		if update != nil {
			update()
		}
		s.root = root
	}
	close(s.publication)
	s.publication = nil
	if published && s.pending != nil {
		for _, key := range changed {
			if retentionChange(key) {
				s.pending[key] = true
			}
		}
	}
}

func (e *executor) ensureRetention(ctx context.Context) error {
	s := &e.retention
	for {
		s.mu.Lock()
		if s.image.Load() != nil {
			s.mu.Unlock()
			return nil
		}
		wait := s.building
		if wait == nil {
			wait = s.publication
		}
		if wait == nil {
			s.building = make(chan struct{})
			s.pending = make(map[paged.Key]bool)
			s.mu.Unlock()
			break
		}
		s.mu.Unlock()
		select {
		case <-wait:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	defer func() {
		s.mu.Lock()
		s.pending = nil
		close(s.building)
		s.building = nil
		s.mu.Unlock()
	}()
	p, err := e.loadRetentionControl(ctx)
	if err != nil {
		return err
	}
	for {
		s.mu.Lock()
		if wait := s.publication; wait != nil {
			s.mu.Unlock()
			select {
			case <-wait:
				continue
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		if len(s.pending) == 0 {
			s.root = e.data.Current()
			s.image.Store(p)
			s.pending = nil
			s.mu.Unlock()
			return nil
		}
		pending := s.pending
		s.pending = make(map[paged.Key]bool)
		s.mu.Unlock()
		keys := slices.Collect(maps.Keys(pending))
		if err := e.data.Read(ctx, func(v *paged.View) error {
			apply, err := p.changes(v, keys)
			if err == nil {
				apply()
			}
			return err
		}); err != nil {
			return err
		}
	}
}
