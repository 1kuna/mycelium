package myce

import (
	"context"
	"database/sql"
	"maps"
	"sync"
	"sync/atomic"
)

// One goroutine applies every waiting request, each with its own undo, then
// commits the rows the group changed in one SQLite transaction and answers
// them all. A request waits for at most the group in progress and its own.
// There are no writer classes: every waiting request joins the next group.
type queueWriter struct {
	mu      sync.Mutex
	pending []*writeRequest
	running bool
}

type writeRequest struct {
	ctx             context.Context
	fn              func() error
	committed       func()
	cancelWait      bool // An upload request: cancellation before its turn skips it.
	observationOnly bool
	available       bool         // Checkpoint availability, probed by the caller.
	state           atomic.Int32 // writeWaiting, writeTaken or writeAbandoned
	err             error
	done            chan struct{}
}

const (
	writeWaiting int32 = iota
	writeTaken
	writeAbandoned
)

// Every mutation is atomic and durable; failed writes restore the previous state.
func (q *Queue) update(fn func() error) error {
	return q.updateRequest(context.Background(), fn)
}

func (q *Queue) updateRequest(ctx context.Context, fn func() error) error {
	return q.updateTransaction(ctx, fn, false, nil)
}

// Upload persistence may abandon a pending transaction before it is applied.
// Ordinary transactions must still run cleanup when their request is cancelled.
func (q *Queue) updateUploadRequest(ctx context.Context, fn func() error) error {
	return q.updateTransaction(ctx, fn, true, nil)
}

func (q *Queue) updateTransaction(ctx context.Context, fn func() error, cancelWait bool, committed func()) error {
	return q.updateTransactionMode(ctx, fn, cancelWait, committed, false)
}

func (q *Queue) updateTransactionMode(ctx context.Context, fn func() error, cancelWait bool, committed func(), observationOnly bool) error {
	if q.stopping.Load() {
		return queueStopping()
	}
	if cancelWait {
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	// Probe on the caller's goroutine, never inside the writer: a probe may be
	// slow or itself submit a write.
	available := true
	if !q.simulation && !observationOnly && q.sharedWriter == nil {
		if q.checkpointProbe != nil {
			available = q.checkpointProbe()
		} else {
			available = q.recentCheckpointAvailability()
		}
	}
	r := &writeRequest{ctx: ctx, fn: fn, committed: committed, cancelWait: cancelWait, observationOnly: observationOnly, available: available, done: make(chan struct{})}
	w := &q.writer
	q.mu.waiting.Add(1) // Queue progress counts requests waiting for the writer.
	w.mu.Lock()
	w.pending = append(w.pending, r)
	if !w.running {
		w.running = true
		go q.runWriter()
	}
	w.mu.Unlock()
	if cancelWait && ctx.Done() != nil {
		select {
		case <-r.done:
		case <-ctx.Done():
			if r.state.CompareAndSwap(writeWaiting, writeAbandoned) {
				q.mu.waiting.Add(-1)
				return ctx.Err()
			}
			<-r.done
		}
	} else {
		<-r.done
	}
	return r.err
}

// The goroutine exits when nothing waits, so an idle or closed queue leaks none.
func (q *Queue) runWriter() {
	w := &q.writer
	for {
		w.mu.Lock()
		group := w.pending
		w.pending = nil
		if len(group) == 0 {
			w.running = false
			w.mu.Unlock()
			return
		}
		w.mu.Unlock()
		for _, r := range q.applyWriteGroup(group) {
			close(r.done)
		}
	}
}

// Undo for one sub-transaction, and the merged first-touch undo of a group.
type writeUndo struct {
	records        recordUndo
	jobs           map[string]*Job
	submissions    map[string]*submissionRecord
	machines       map[string]*Machine
	catalogs       map[string]catalogPrevious
	staleness      map[string]string
	healthChanged  map[int]bool
	inputClaims    map[string]struct{}
	referenceAdds  map[string]bool
	contacts       *contactTransaction
	calls          map[string]*ModelCall
	unreported     map[string]bool
	networkQuiet   bool
	restartService restartServiceWindow
	models         ModelConfig
	environments   EnvironmentCatalog
	environmentRev uint64
	memoryEvidence *memoryEvidence
	editingClaims  bool
}

func (q *Queue) beginWriteMember() (*writeUndo, error) {
	old, err := q.beginRecords()
	if err != nil {
		return nil, err
	}
	// commitRecords closes these between transactions; members of one group
	// never reach it, so each member starts its own copy-on-write state.
	q.records.editingInputClaims, q.records.inputClaims, q.records.referenceAdds = false, nil, nil
	u := &writeUndo{records: old, networkQuiet: q.networkQuiet, restartService: q.restartService,
		models: q.models, environments: q.environments, environmentRev: q.environmentRevision,
		calls: make(map[string]*ModelCall, len(q.calls)), unreported: maps.Clone(q.unreported),
		contacts: &contactTransaction{}}
	for id, c := range q.calls {
		copy := *c
		u.calls[id] = &copy
	}
	if q.memoryEvidencePending != nil {
		u.memoryEvidence = q.memoryEvidencePending
		q.memoryEvidencePending = q.memoryEvidencePending.restage()
	}
	q.contactTransaction = u.contacts
	return u, nil
}

// Restore everything this undo saved, then close the record journal.
func (q *Queue) rollbackWrite(u *writeUndo) {
	q.models, q.environments, q.environmentRevision = u.models, u.environments, u.environmentRev
	q.calls, q.unreported = u.calls, u.unreported
	q.networkQuiet, q.restartService = u.networkQuiet, u.restartService
	q.memoryEvidencePending = u.memoryEvidence
	q.rollbackContacts(u.contacts)
	q.rollbackRecords(u.records)
	q.hostMemoryLedgers = nil // Never retain diagnostic inputs from an aborted writer.
	q.maintenance = &queueMaintenance{}
}

// Fold a committed member's journal into the group's, keeping first touches.
func (q *Queue) mergeWriteMember(g *writeUndo, m *writeUndo) *writeUndo {
	r, memberContacts := q.records, m.contacts
	if g == nil {
		g = m
		g.jobs, g.submissions, g.machines, g.catalogs = map[string]*Job{}, map[string]*submissionRecord{}, map[string]*Machine{}, map[string]catalogPrevious{}
		g.staleness, g.healthChanged, g.inputClaims, g.referenceAdds = map[string]string{}, map[int]bool{}, map[string]struct{}{}, map[string]bool{}
		g.contacts = &contactTransaction{before: map[string]*workerContact{}}
	}
	for id, v := range r.jobs {
		if _, ok := g.jobs[id]; !ok {
			g.jobs[id] = v
		}
	}
	for id, v := range r.submissions {
		if _, ok := g.submissions[id]; !ok {
			g.submissions[id] = v
		}
	}
	for id, v := range r.machines {
		if _, ok := g.machines[id]; !ok {
			g.machines[id] = v
		}
	}
	for id, v := range r.catalogUndo {
		if _, ok := g.catalogs[id]; !ok {
			g.catalogs[id] = v
		}
	}
	for id, v := range r.staleness {
		if _, ok := g.staleness[id]; !ok {
			g.staleness[id] = v
		}
	}
	for id, v := range memberContacts.before {
		if _, ok := g.contacts.before[id]; !ok {
			g.contacts.before[id] = v
		}
	}
	maps.Copy(g.healthChanged, r.healthChanged)
	maps.Copy(g.inputClaims, r.inputClaims)
	maps.Copy(g.referenceAdds, r.referenceAdds)
	g.editingClaims = g.editingClaims || r.editingInputClaims
	// Later members read this member's rows through the indexes, and the next
	// beginRecords compares the counts to detect imported rows. Reference adds
	// stay pending until the commit: only the commit phase reads them.
	q.indexTouchedRecords()
	return g
}

// Reinstall the group's journal so persistence, commit and rollback see every
// row the group touched.
func (q *Queue) installWriteGroup(g *writeUndo) {
	r := q.records
	r.updating = true
	r.jobs, r.submissions, r.machines, r.catalogUndo, r.staleness = g.jobs, g.submissions, g.machines, g.catalogs, g.staleness
	r.healthChanged, r.referenceAdds = g.healthChanged, g.referenceAdds
	r.editingInputClaims = g.editingClaims
	r.inputClaims = nil
	if len(g.inputClaims) != 0 {
		r.inputClaims = g.inputClaims
	}
	q.contactTransaction = g.contacts
}

// Returns the requests it took. Each is taken at its own turn, so one
// abandoned while earlier members ran is skipped and commits nothing.
func (q *Queue) applyWriteGroup(pending []*writeRequest) (group []*writeRequest) {
	q.mu.Lock()
	defer q.mu.Unlock()
	take := func(r *writeRequest) bool {
		if !r.state.CompareAndSwap(writeWaiting, writeTaken) {
			return false
		}
		q.mu.waiting.Add(-1)
		group = append(group, r)
		return true
	}
	var idle idleCapture
	defer func() {
		if idle.index != nil {
			q.offerIdleCapture(idle)
		}
	}()
	defer func() { q.maintenance = nil; q.contactTransaction = nil }()
	q.usageWrites = nil
	// Each member is its own transaction at its own clock reading: its own
	// cancellation, checkpoint probe, usage accounting, maintenance pass and
	// frozen qualification predicates. Nothing one member computed is a fence
	// for the next, and each sees the members before it as committed; only
	// the SQLite commit is shared.
	enter := func(r *writeRequest) func() {
		if !r.observationOnly {
			q.nasAvailable = r.available
		}
		q.maintenance = &queueMaintenance{}
		done := q.memoizeExtensionQualifications(nil)
		if !r.observationOnly {
			q.accountUsage(q.clock.Now())
		}
		return done
	}
	if q.simulation {
		for _, r := range pending {
			if !take(r) {
				continue
			}
			// Simulation aborts on any error; it never resumes a failed mutation.
			done := enter(r)
			if r.err = r.fn(); r.err == nil {
				q.settleMaintenance()
				if r.committed != nil {
					r.committed()
				}
			}
			done()
		}
		return
	}
	var audit func() error
	var g *writeUndo
	var applied []*writeRequest
	observationOnly := true
	for _, r := range pending {
		if !take(r) {
			continue
		}
		if q.stopping.Load() {
			r.err = queueStopping()
			continue
		}
		// The caller may lose the abandon race to take; the turn still honours it.
		if r.cancelWait {
			if r.err = r.ctx.Err(); r.err != nil {
				continue
			}
		}
		// Revocation uses this same writer. A scoped operation queued before
		// revocation cannot commit after it.
		if r.err = credentialStillActive(r.ctx); r.err != nil {
			continue
		}
		u, err := q.beginWriteMember()
		if err != nil {
			r.err = err
			continue
		}
		if audit == nil && auditQueueRecords != nil {
			audit = auditQueueRecords(q)
		}
		usageRows := len(q.usageWrites)
		done := enter(r)
		err = r.fn()
		// A request that loses the shutdown race retries from durable worker
		// state. Do not publish its speculative decisions after the fence.
		if err == nil && q.stopping.Load() {
			err = queueStopping()
		}
		if err == nil && !r.observationOnly {
			q.settleMaintenance()
		}
		done()
		if err != nil {
			r.err = err
			q.usageWrites = q.usageWrites[:usageRows]
			q.rollbackWrite(u)
			continue
		}
		g = q.mergeWriteMember(g, u)
		// Later members see this one as committed: a revision fence taken
		// before the group no longer matches the rows this member changed.
		q.fileReferenceRevision++
		applied = append(applied, r)
		observationOnly = observationOnly && r.observationOnly
	}
	if g == nil {
		return
	}
	q.installWriteGroup(g)
	defer q.memoizeExtensionQualifications(nil)()
	err := error(nil)
	if !observationOnly {
		// Derive diagnostics from this group's journal. The writer turn keeps
		// the inputs stable while readers use the last commit.
		_ = q.withoutQueueMutex(func() error {
			q.detectHealth()
			return nil
		})
		if q.stopping.Load() {
			err = queueStopping()
		}
		if err == nil {
			q.releaseFileUploadMarkers()
		}
	}
	if err == nil && audit != nil {
		err = audit()
	}
	if err == nil {
		err = q.persistUsage(observationOnly)
	}
	if err != nil {
		q.rollbackWrite(g)
		for _, r := range applied {
			r.err = err
		}
		return
	}
	q.memoryEvidencePending = nil
	q.observationCacheBudget.mutation(q.clock.Now())
	if q.wake != nil {
		close(q.wake)
		q.wake = make(chan struct{})
	}
	q.publishWaitStates(g.calls)
	q.invalidateCallSnapshots(g.calls)
	q.invalidateReleaseSnapshots(g.records.base.HostReleases)
	q.invalidateTerminalStatus()
	// Freeze contact while the group's active-job index is still selected.
	q.publishReadRuntime()
	q.commitRecords()
	q.publishFleetQueueInstructionGate()
	if !observationOnly && q.idleHistory.db != nil {
		q.idleRevision++
		idle = idleCapture{index: q.publishedReads.Load(), revision: q.idleRevision}
	}
	for _, r := range applied {
		if r.committed != nil {
			r.committed()
		}
	}
	return group
}

// The writer turn fences the speculative state, including before any SQL is
// sent. Readers of the mutable state stay behind the journal barrier.
func (q *Queue) withoutQueueMutex(work func() error) error {
	return q.mu.commitOutsideLock(true, work)
}

// A batch owns only SQLite row operations and their captured values. Queue
// decisions, including time and attempt fences, are evaluated before it runs.
type queueWriteBatch struct {
	rows []queueRowWrite
}

type queueRowWrite struct {
	query string
	args  []any
	count *int64
	miss  error // Require exactly one row; abort the entire transaction otherwise.
}

func (b *queueWriteBatch) add(query string, args ...any) {
	b.rows = append(b.rows, queueRowWrite{query: query, args: args})
}

// applyRows is also used by startup evidence repairs, before a queue can
// serve requests. It owns no queue data or scheduling decisions.
func (b *queueWriteBatch) applyRows(ctx context.Context, tx *sql.Tx, observe func(string, []any)) error {
	for _, row := range b.rows {
		result, err := tx.ExecContext(ctx, row.query, row.args...)
		if err != nil {
			return queueWriteError{err}
		}
		if row.count != nil || row.miss != nil {
			n, err := result.RowsAffected()
			if err != nil {
				return queueWriteError{err}
			}
			if row.miss != nil && n != 1 {
				return row.miss
			}
			if row.count != nil {
				*row.count = n
			}
		}
		if observe != nil {
			observe(row.query, row.args)
		}
	}
	return nil
}

// The caller holds the turn and its state is committed; the rows commit with
// the physical lock released.
func (q *Queue) writeQueue(batch *queueWriteBatch) error {
	return q.commitRows(context.Background(), batch, false)
}

func (q *Queue) writeDetachedQueue(ctx context.Context, batch *queueWriteBatch) error {
	if err := lockUploadContext(ctx, q.mu.Lock, q.mu.Unlock); err != nil {
		return err
	}
	defer q.mu.Unlock()
	return q.commitRows(ctx, batch, false)
}

func (q *Queue) commitRows(ctx context.Context, batch *queueWriteBatch, speculative bool) error {
	if len(batch.rows) == 0 && q.sharedWriter == nil {
		return nil
	}
	return q.mu.commitOutsideLock(speculative, func() error {
		err := queueSQLiteWriter{db: q.db, observe: q.observeQueueRow, shared: q.sharedWriter}.apply(ctx, batch)
		if err == nil && q.sharedWriter == nil {
			// Pace checkpoints on a reused WAL by logical work.
			q.walCheckpoint.pages.Add(uint64(len(batch.rows)))
		}
		return err
	})
}

// Startup evidence migrations also use this writer, without a live queue turn.
type queueSQLiteWriter struct {
	db      *sql.DB
	observe func(string, []any)
	shared  *sharedQueueWriter
}

func (w queueSQLiteWriter) apply(ctx context.Context, batch *queueWriteBatch) error {
	if w.shared != nil {
		if err := w.shared.apply(ctx, w.db, batch, w.observe); err != nil {
			return queueWriteError{err}
		}
		return nil
	}
	conn, err := w.db.Conn(ctx)
	if err != nil {
		return queueWriteError{err}
	}
	defer conn.Close()
	tx, err := conn.BeginTx(ctx, nil)
	if err != nil {
		return queueWriteError{err}
	}
	defer tx.Rollback()
	if err := batch.applyRows(ctx, tx, w.observe); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		// Some SQLite commit errors (including BUSY) leave the transaction
		// open. database/sql has already ended its Tx, so clean the pinned
		// connection before returning it to the pool.
		_, _ = conn.ExecContext(context.WithoutCancel(ctx), "ROLLBACK")
		return queueWriteError{err}
	}
	return nil
}

type queueWriteError struct{ err error }

func (e queueWriteError) Error() string { return "queue SQLite write: " + e.err.Error() }
func (e queueWriteError) Unwrap() error { return e.err }
