package myce

import (
	"bytes"
	"context"
	"encoding/json"
	"maps"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// Immutable AVL records share unchanged branches across commits. Publication is
// proportional to changed records, not retained history. A reader takes one
// root pointer under q.mu; traversal, decoding and projection own no live lock.
// Old roots are reclaimed normally when their last reader finishes.
type readNode struct {
	key          string
	record       *readRecord
	left, right  *readNode
	height, live int
}
type readRecord struct {
	data      []byte              // The persistence journal already owns immutable encodings.
	stateRoot *publishedStateRoot // Only the state record has reusable attachments.
	mutable   bool
	once      sync.Once
	decoded   atomic.Bool
	value     any
	err       error
}

type publishedStateRoot struct {
	queueStateEncoding
	claimsRevision uint64
	// These generations are replaced by diagnostics and copied on the first
	// input-claim edit, so readers may borrow them across commits.
	claims map[string]FileInputClaim
}

func readHeight(n *readNode) int {
	if n == nil {
		return 0
	}
	return n.height
}
func readLive(n *readNode) int {
	if n == nil {
		return 0
	}
	return n.live
}
func readBranch(key string, record *readRecord, left, right *readNode) *readNode {
	n := &readNode{key: key, record: record, left: left, right: right, height: 1 + max(readHeight(left), readHeight(right)), live: readLive(left) + readLive(right)}
	if record.mutable {
		n.live++
	}
	return n
}
func readRotateLeft(n *readNode) *readNode {
	r := n.right
	return readBranch(r.key, r.record, readBranch(n.key, n.record, n.left, r.left), r.right)
}
func readRotateRight(n *readNode) *readNode {
	l := n.left
	return readBranch(l.key, l.record, l.left, readBranch(n.key, n.record, l.right, n.right))
}
func readBalance(n *readNode) *readNode {
	if readHeight(n.left)-readHeight(n.right) > 1 {
		if readHeight(n.left.left) < readHeight(n.left.right) {
			n = readBranch(n.key, n.record, readRotateLeft(n.left), n.right)
		}
		return readRotateRight(n)
	}
	if readHeight(n.right)-readHeight(n.left) > 1 {
		if readHeight(n.right.right) < readHeight(n.right.left) {
			n = readBranch(n.key, n.record, n.left, readRotateRight(n.right))
		}
		return readRotateLeft(n)
	}
	return n
}
func readPut(n *readNode, key string, record *readRecord) *readNode {
	if n == nil {
		if record == nil {
			return nil
		}
		return readBranch(key, record, nil, nil)
	}
	if key < n.key {
		return readBalance(readBranch(n.key, n.record, readPut(n.left, key, record), n.right))
	}
	if key > n.key {
		return readBalance(readBranch(n.key, n.record, n.left, readPut(n.right, key, record)))
	}
	if record != nil {
		return readBranch(key, record, n.left, n.right)
	}
	if n.left == nil {
		return n.right
	}
	if n.right == nil {
		return n.left
	}
	next := n.right
	for next.left != nil {
		next = next.left
	}
	return readBalance(readBranch(next.key, next.record, n.left, readPut(n.right, next.key, nil)))
}
func readGet(n *readNode, key string) *readRecord {
	for n != nil {
		if key == n.key {
			return n.record
		}
		if key < n.key {
			n = n.left
		} else {
			n = n.right
		}
	}
	return nil
}
func readWalk(n *readNode, live bool, visit func(string, *readRecord)) {
	if n == nil || live && n.live == 0 {
		return
	}
	readWalk(n.left, live, visit)
	if !live || n.record.mutable {
		visit(n.key, n.record)
	}
	readWalk(n.right, live, visit)
}

// Decode each immutable record once, outside q.mu. Ledger history has a separate
// paginated API and is never an input to receipt/status diagnostics.
type discardReadJSON struct{}

func (*discardReadJSON) UnmarshalJSON([]byte) error { return nil }
func decodeReadJob(data []byte) (*Job, error) {
	type job Job
	out := &Job{}
	data, err := expandJobRecord(data)
	if err != nil {
		return out, err
	}
	wire := struct {
		*job
		LedgerEntries discardReadJSON `json:"ledger_entries"`
	}{job: (*job)(out)}
	return out, json.Unmarshal(data, &wire)
}

// decodeStatusRow decodes a settled row for status without the payloads its
// redaction drops: the ledger, frozen extensions and environment recipes.
func decodeStatusRow(data []byte) (*Job, error) {
	type job Job
	out := &Job{}
	data, err := expandJobRecord(data)
	if err != nil {
		return out, err
	}
	wire := struct {
		*job
		LedgerEntries             discardReadJSON `json:"ledger_entries"`
		Extensions                discardReadJSON `json:"extensions"`
		EnvironmentRecipes        discardReadJSON `json:"environment_recipes"`
		SidecarEnvironmentRecipes discardReadJSON `json:"sidecar_environment_recipes"`
	}{job: (*job)(out)}
	return out, json.Unmarshal(data, &wire)
}

type readSubmissionJob Job

func (j *readSubmissionJob) UnmarshalJSON(data []byte) error {
	value, err := decodeReadJob(data)
	*j = readSubmissionJob(*value)
	return err
}

func decodeReadSubmission(data []byte) (*submissionRecord, error) {
	type submission submissionRecord
	out := &submissionRecord{}
	wire := struct {
		*submission
		Job *readSubmissionJob `json:"job"`
	}{submission: (*submission)(out)}
	err := json.Unmarshal(data, &wire)
	out.Job = (*Job)(wire.Job)
	return out, err
}

func (r *readRecord) decode(key string) (any, error) {
	if r.decoded.Load() {
		return r.value, r.err
	}
	r.once.Do(func() {
		defer r.decoded.Store(true)
		group, _, _ := strings.Cut(key, "/")
		switch group {
		case "jobs":
			r.value, r.err = decodeReadJob(r.data)
		case "state":
			out := &state{}
			r.err = json.Unmarshal(r.data, out)
			if r.stateRoot != nil {
				out.FileInputClaims = r.stateRoot.claims
			}
			r.value = out
		case "submissions":
			r.value, r.err = decodeReadSubmission(r.data)
		case "extensions":
			out := &Extension{}
			r.err = json.Unmarshal(r.data, out)
			r.value = out
		case "work_observations":
			out := &WorkObservation{}
			r.err = json.Unmarshal(r.data, out)
			r.value = out
		case "storage_observations":
			out := &StorageObservation{}
			r.err = json.Unmarshal(r.data, out)
			r.value = out
		case "external_memory":
			out := &externalMemoryRing{}
			r.err = json.Unmarshal(r.data, out)
			r.value = out
		case "health_events":
			out := &HealthAlert{}
			r.err = json.Unmarshal(r.data, out)
			r.value = out
		}
	})
	return r.value, r.err
}

// Only successful commits publish. Rollback neither advances the root nor
// discards a reader's lazy decoded records. Snapshot readers use no SQLite I/O.
func (q *Queue) publishReadRecords(next map[string][]byte) {
	q.publishReadRecordChanges(next, q.preparePublishedStateRoot())
}

// The writer turn keeps the captured state stable while encoding. Installation
// happens only after the SQLite write succeeds.
func (q *Queue) preparePublishedStateRoot() *readRecord {
	base := queueBase(q.s, true)
	if q.inputClaimRows {
		base.FileInputClaims = nil
	}
	encoded, err := q.encodeStateRoot(base)
	if err != nil {
		return nil
	}
	old := readGet(q.readRoot, "state")
	if old != nil && old.stateRoot != nil && old.stateRoot.claimsRevision == q.fileInputClaimsRevision && encoded.equal(old.stateRoot.queueStateEncoding) {
		return old
	}
	root := &publishedStateRoot{queueStateEncoding: encoded, claimsRevision: q.fileInputClaimsRevision}
	if len(q.s.FileInputClaims) > 0 {
		root.claims = q.s.FileInputClaims
	}
	return &readRecord{data: encoded.base, stateRoot: root}
}

func (q *Queue) publishReadRecordChanges(next map[string][]byte, stateRecord *readRecord) {
	if q.records != nil && len(q.records.staleness) > 0 {
		next = maps.Clone(next)
		for id := range q.records.staleness {
			if _, ok := q.s.WorkObservations[id]; ok {
				next["work_observations/"+id] = []byte("view")
			}
		}
	}
	held := q.heldJobs()
	for key, data := range next {
		// The immutable read schema remains assembled; durable inventories are rows.
		if strings.HasPrefix(key, "machines/") || strings.HasPrefix(key, inputClaimRowPrefix) {
			continue
		}
		if key == "state" {
			if stateRecord != readGet(q.readRoot, key) {
				q.readRoot = readPut(q.readRoot, key, stateRecord)
			}
			continue
		}

		if id, ok := strings.CutPrefix(key, "jobs/"); ok {
			if j := q.s.Jobs[id]; len(data) > 0 && j != nil && !residentJob(j, held) {
				// A settled job leaves the tree for SQLite; its entry lists it.
				q.readRoot = readPut(q.readRoot, key, nil)
				q.putSettledEntry(id, settledEntryOf(j))
				continue
			}
			q.dropSettledEntry(id)
		}

		// Read snapshots include recomputable diagnostics; SQLite keeps decisions.
		// Encode only the records already selected by the transaction journal.
		if len(data) > 0 {
			if id, ok := strings.CutPrefix(key, "work_observations/"); ok {
				_, view := q.records.staleness[id]
				if p, exists := q.s.WorkObservations[id]; exists && (view || p.StaleReason != "") {
					data, _ = json.Marshal(p)
				}
			}
		}

		mutable := false
		if len(data) > 0 {
			if id, ok := strings.CutPrefix(key, "jobs/"); ok {
				mutable = mutableJob(q.s.Jobs[id])
			}
			if id, ok := strings.CutPrefix(key, "submissions/"); ok {
				r := q.s.Submissions[id]
				mutable = r != nil && r.Job != nil && mutableJob(r.Job)
			}
		}
		old := readGet(q.readRoot, key)
		// Reference bytes need not change when their job's custody clears.
		// Liveness belongs to this generation, just like its committed bytes.
		if len(data) > 0 && old != nil && old.mutable == mutable && bytes.Equal(old.data, data) {
			continue
		}
		var record *readRecord
		if len(data) > 0 {
			record = &readRecord{data: data, mutable: mutable}
		}
		q.readRoot = readPut(q.readRoot, key, record)
	}
}

// Configuration is replaced by its setters; compare with a detached copy so
// unchanged commits reuse it.
func (q *Queue) publishReadRuntime() {
	if q.readEnvironments == nil || !reflect.DeepEqual(*q.readEnvironments, q.environments) {
		value := copyObservationValue(reflect.ValueOf(q.environments)).Interface().(EnvironmentCatalog)
		q.readEnvironments = &value
	}
	q.readSeq++
	q.readGeneration = &readGeneration{root: q.readRoot, seq: q.readSeq}
	q.readSamples = make(map[string]map[attemptKey]hostMemorySample, len(q.hostMemorySamples))
	for id, samples := range q.hostMemorySamples {
		q.readSamples[id] = maps.Clone(samples)
	}
	q.publishedReads.Store(&publishedReadIndex{root: q.readRoot, capture: q.freezeReadCapture()})
	q.publishPlan()
}

// q.mu is held. Startup configuration setters change capture inputs (file
// store, retention, grace and loss settings) without a commit. Republish the
// unchanged records with that configuration, so committed reads include it.
func (q *Queue) republishReads() {
	if q.readGeneration != nil && (q.records == nil || !q.records.updating) {
		q.publishReadRuntime()
	}
}

// q.mu is held. An accepted log renews worker contact without a commit.
// Republish the capture (contact, freshness and ledgers) over the same records,
// so committed reads see that contact without taking q.mu themselves.
func (q *Queue) republishContact() {
	index := q.publishedReads.Load()
	if index == nil {
		return
	}
	next := *index
	next.capture = q.freezeReadCapture()
	q.publishedReads.Store(&next)
}

// Prefix resolution needs only immutable committed identities. A cache hit
// must not queue behind the writer merely to resolve the same job again.
type publishedReadIndex struct {
	root    *readNode
	capture *committedReadCapture
}

// One response projects one publication. Pinning it in the request context lets
// nested status projections and the cache agree on the generation they used.
type pinnedReadKey struct{}

func pinRead(ctx context.Context, index *publishedReadIndex) context.Context {
	if index == nil {
		return ctx
	}
	return context.WithValue(ctx, pinnedReadKey{}, index)
}

func (q *Queue) readIndex(ctx context.Context) *publishedReadIndex {
	if index, ok := ctx.Value(pinnedReadKey{}).(*publishedReadIndex); ok {
		return index
	}
	return q.publishedReads.Load()
}

// committedClock is a detached view's projection clock plus the time its
// committed inputs were published. Freshness reports the latter's age.
type committedClock struct{ at, committed time.Time }

func (c committedClock) Now() time.Time { return c.at }

// readCommitted is when the state behind a view was captured. A live capture
// is current at its own clock.
func readCommitted(c Clock) time.Time {
	if v, ok := c.(committedClock); ok {
		return v.committed
	}
	return c.Now()
}

// A generation decodes its committed view once, off the writer path.
// Concurrent readers share it read-only; they never share a planner or a
// projected response.
type readGeneration struct {
	root *readNode
	seq  uint64 // Publication order; the published plan names the generation it read.
	once sync.Once
	view state
	err  error
}

// live decodes the generation's view: the state record, live jobs and
// submissions, catalogs, health events and the terminal qualification
// answers current inventory names. Settled history is neither decoded nor
// charged; a settled job a reader needs is read by ID.
func (g *readGeneration) live(ctx context.Context) (state, error) {
	g.once.Do(func() { g.view, g.err = g.decodeView() })
	if g.err != nil {
		return state{}, g.err
	}
	return g.view, ctx.Err()
}

func (g *readGeneration) decodeView() (state, error) {
	value, err := readGet(g.root, "state").decode("state")
	if err != nil {
		return state{}, err
	}
	s := *(value.(*state))
	s.Jobs = map[string]*Job{}
	s.Submissions = map[string]*submissionRecord{}
	s.Extensions = map[string]Extension{}
	s.WorkObservations = map[string]WorkObservation{}
	s.StorageObservations = map[string]StorageObservation{}
	s.ExternalMemory = map[string]*externalMemoryRing{}
	visit := func(key string, record *readRecord) {
		if err != nil {
			return
		}
		var value any
		if value, err = record.decode(key); err != nil {
			return
		}
		group, name, _ := strings.Cut(key, "/")
		switch group {
		case "jobs":
			s.Jobs[name] = value.(*Job)
		case "submissions":
			s.Submissions[name] = value.(*submissionRecord)
		case "extensions":
			s.Extensions[name] = *value.(*Extension)
		case "work_observations":
			s.WorkObservations[name] = *value.(*WorkObservation)
		case "storage_observations":
			s.StorageObservations[name] = *value.(*StorageObservation)
		case "external_memory":
			s.ExternalMemory[name] = value.(*externalMemoryRing)
		case "health_events":
			index, e := strconv.Atoi(name)
			if e != nil {
				err = e
				return
			}
			for len(s.Health.Events) <= index {
				s.Health.Events = append(s.Health.Events, HealthAlert{})
			}
			s.Health.Events[index] = *value.(*HealthAlert)
		}
	}
	readWalk(g.root, true, visit)
	for _, prefix := range [...]string{"extensions/", "work_observations/", "storage_observations/", "external_memory/", "health_events/"} {
		readWalkPrefix(g.root, prefix, visit)
	}
	if err != nil {
		return state{}, err
	}
	// Live keyed answers share the job in this generation. Copy only the
	// reference wrapper: decoded records can be shared by older generations
	// whose job bytes differ.
	for key, record := range s.Submissions {
		if record.Job == nil && s.Jobs[record.JobID] != nil {
			copy := *record
			copy.Job = s.Jobs[record.JobID]
			s.Submissions[key] = &copy
		}
	}
	return s, g.addCheckAnswers(&s)
}

// addCheckAnswers adds the terminal unqualified checks current inventory
// names, for diagnostics and no-execution proof.
func (g *readGeneration) addCheckAnswers(s *state) error {
	visit := func(reports []ExtensionReport) error {
		for _, r := range reports {
			if !terminalAutomaticCheckReport(r) {
				continue
			}
			key := submissionDigest("extension-check", r.CheckID)
			record := readGet(g.root, "submissions/"+key)
			if s.Submissions[key] != nil || record == nil {
				continue
			}
			value, err := record.decode("submissions/" + key)
			if err != nil {
				return err
			}
			answer := *value.(*submissionRecord)
			if answer.Job == nil {
				if answer.Job, err = g.job(answer.JobID); err != nil {
					return err
				}
			}
			if answer.Job != nil && answer.Job.State == r.CheckState {
				s.Submissions[key] = &answer
			}
		}
		return nil
	}
	for _, m := range s.Machines {
		if err := visit(m.ExtensionReports); err != nil {
			return err
		}
		for _, d := range m.Devices {
			if err := visit(d.ExtensionReports); err != nil {
				return err
			}
		}
	}
	return nil
}

// withResident is the view plus the resident settled jobs ids names, or every
// resident job when ids is nil: a reservation or host release consults its
// job after it became history.
func (g *readGeneration) withResident(ctx context.Context, ids []string) (state, error) {
	s, err := g.live(ctx)
	if err != nil {
		return state{}, err
	}
	extra := map[string]*Job{}
	add := func(id string) {
		if j, e := g.job(id); e != nil {
			err = e
		} else if j != nil && s.Jobs[id] == nil {
			extra[id] = j
		}
	}
	if ids == nil {
		readWalkPrefix(g.root, "jobs/", func(key string, _ *readRecord) { add(strings.TrimPrefix(key, "jobs/")) })
	}
	for _, id := range ids {
		add(id)
	}
	if err != nil {
		return state{}, err
	}
	s.Jobs = withJobs(s.Jobs, extra)
	return s, ctx.Err()
}

// job decodes one committed job record.
func (g *readGeneration) job(id string) (*Job, error) {
	record := readGet(g.root, "jobs/"+id)
	if record == nil {
		return nil, nil
	}
	value, err := record.decode("jobs/" + id)
	if err != nil {
		return nil, err
	}
	return value.(*Job), nil
}

func readWalkPrefix(n *readNode, prefix string, visit func(string, *readRecord)) {
	if n == nil {
		return
	}
	if n.key >= prefix {
		readWalkPrefix(n.left, prefix, visit)
	}
	if strings.HasPrefix(n.key, prefix) {
		visit(n.key, n.record)
	}
	if n.key < prefix || strings.HasPrefix(n.key, prefix) {
		readWalkPrefix(n.right, prefix, visit)
	}
}

// A commit publishes the complete observation context with its immutable root.
// Readers never combine committed records with mutable metadata from a writer.
type readFreshness struct {
	lastSeen   time.Time
	unreported bool
}
type committedReadCapture struct {
	generation    *readGeneration
	environments  *EnvironmentCatalog
	source        *Queue
	contactInputs *Queue // Immutable scalar inputs; derive contact diagnostics off-lock.
	ledgers       map[string]observationMachineLedger
	fresh         map[string]readFreshness
	retained      int                 // retained jobs, for the compact summary
	delivery      HealthAlertDelivery // counts over retained health events
	notify        []StatusNotify      // failing completion notifications
}

func (q *Queue) freezeReadCapture() *committedReadCapture {
	generation, environments := q.readGeneration, q.readEnvironments
	source := &Queue{clock: frozenClock(q.clock.Now()), nasAvailable: q.nasAvailable,
		lossTimeouts: q.lossTimeouts, productionInfrastructureRetries: q.productionInfrastructureRetries,
		networkQuiet: q.networkQuiet, root: q.root, files: q.files, fileCheckpoints: q.fileCheckpoints, diskHost: q.diskHost, controlCPU: q.controlCPU, fileRetention: q.fileRetention, hostMemorySamples: q.readSamples, memoryEvidence: q.memoryEvidence, detachedRead: true,
		placementRev: q.placementRev, poolLastStop: maps.Clone(q.poolLastStop)}
	source.hostMemoryLedgers = q.hostMemoryLedgers
	source.fleetQueue = q.fleetQueueSnapshot()
	source.sharedFilesBlocked = !q.sharedFilesReady()
	q.fleetCadenceMu.Lock()
	if len(q.fleetCadence) > 0 {
		source.fleetCadence = make(map[string]*fleetProofCadence, len(q.fleetCadence))
		for session, cadence := range q.fleetCadence {
			copy := *cadence
			source.fleetCadence[session] = &copy
		}
	}
	q.fleetCadenceMu.Unlock()
	ledgers := make(map[string]observationMachineLedger, len(q.s.Machines))
	fresh := make(map[string]readFreshness, len(q.s.Machines))
	for key, m := range q.s.Machines {
		ledgers[key] = q.machineLedger(m)
		fresh[key] = readFreshness{m.LastSeen, q.unreported[key]}
	}
	return &committedReadCapture{generation: generation, environments: environments, source: source,
		contactInputs: q.captureContactInputs(source.clock), ledgers: ledgers, fresh: fresh,
		retained: q.retainedCount(), delivery: *q.healthAlertDelivery(), notify: q.notifyFailures()}
}

// readQueue is the view for a receipt or a full document. A settled
// receipt's job comes from its committed row.
func (capture *committedReadCapture) readQueue(ctx context.Context, settled *Job, readAt time.Time) (*Queue, error) {
	return capture.detachedQueue(ctx, readAt, func(g *readGeneration) (state, error) {
		s, err := g.withResident(ctx, nil)
		if err == nil && settled != nil {
			s.Jobs = withJobs(s.Jobs, map[string]*Job{settled.ID: settled})
		}
		return s, err
	})
}

// statusContactInputs overlays live worker contact on the commit's machine and
// running-work inputs, at the read clock. Pending check-ins are registered under
// contactMu, never q.mu, so a check-in queued behind a long writer still counts
// as contact rather than silence (#684); the reader takes only contactMu.
func (capture *committedReadCapture) statusContactInputs(q *Queue, at time.Time) *Queue {
	base := capture.contactInputs
	v := &Queue{clock: frozenClock(at), lossTimeouts: base.lossTimeouts,
		restartUntil: base.restartUntil, restartControlUntil: base.restartControlUntil, restartGraceDuration: base.restartGraceDuration, restartService: base.restartService,
		s: base.s, contacts: make(map[string]*workerContact, len(base.s.Machines))}
	if base.mu.control != nil {
		v.mu.control = &controlClock{clock: v.clock.Now, at: at, opportunity: q.controlNow()}
	}
	q.contactMu.Lock()
	defer q.contactMu.Unlock()
	v.contactRevision.Store(q.contactRevision.Load())
	for id := range base.s.Machines {
		if c := q.contacts[id]; c != nil {
			copy := *c
			copy.pending = make(map[*checkinContact]struct{}, len(c.pending))
			for pending := range c.pending {
				p := *pending
				copy.pending[&p] = struct{}{}
			}
			v.contacts[id] = &copy
		}
	}
	v.workerPolls = q.cloneWorkerPolls()
	return v
}

// statusQueue is the summary view: current work and the jobs current
// reservations or startup-release fences name, without catalogs. The machines
// section keeps each host's external memory ring.
func (capture *committedReadCapture) statusQueue(ctx context.Context, readAt time.Time, detailMachines bool) (*Queue, error) {
	return capture.detachedQueue(ctx, readAt, func(g *readGeneration) (state, error) {
		s, err := g.live(ctx)
		if err != nil {
			return state{}, err
		}
		var ids []string
		for _, r := range s.Reservations {
			ids = append(ids, r.Job)
		}
		if detailMachines {
			for _, r := range s.HostReleases {
				ids = append(ids, r.Job)
			}
		}
		s, err = g.withResident(ctx, ids)
		s.Extensions, s.WorkObservations, s.StorageObservations, s.Health.Events = nil, nil, nil, nil
		if !detailMachines {
			s.ExternalMemory = nil
		}
		return s, err
	})
}

func (capture *committedReadCapture) detachedQueue(ctx context.Context, readAt time.Time, load func(*readGeneration) (state, error)) (*Queue, error) {
	base := capture.source
	// Preserve the original capture clock and service opportunity while deriving
	// contact. A later read clock may age suspicion, but cannot renew its grace.
	contact, _ := ctx.Value(planContactKey{}).(*Queue)
	if contact == nil {
		contact = capture.contactInputs.frozenStatusContact()
	} else {
		readAt = contact.clock.Now()
	}
	source := &Queue{clock: committedClock{at: readAt, committed: base.clock.Now()}, nasAvailable: base.nasAvailable,
		lossTimeouts: base.lossTimeouts, productionInfrastructureRetries: base.productionInfrastructureRetries,
		restartUntil: contact.restartUntil, restartGraceDuration: contact.restartGraceDuration, restartService: contact.restartService, networkQuiet: base.networkQuiet, root: base.root, files: base.files, fileRetention: base.fileRetention, hostMemorySamples: base.hostMemorySamples,
		contacts: contact.contacts, memoryEvidence: base.memoryEvidence, detachedRead: true,
		placementRev: base.placementRev, poolLastStop: base.poolLastStop}
	source.hostMemoryLedgers = base.hostMemoryLedgers
	source.sharedFilesBlocked = base.sharedFilesBlocked
	source.fileCheckpoints, source.diskHost = base.fileCheckpoints, base.diskHost
	source.fleetCadence, source.fleetQueue = base.fleetCadence, base.fleetQueue
	if contact.mu.control != nil {
		source.mu.control = &controlClock{clock: source.clock.Now, at: source.clock.Now(), opportunity: contact.controlNow()}
	}
	generation, environments := capture.generation, capture.environments
	ledgers, fresh := capture.ledgers, capture.fresh
	var err error
	source.s, err = load(generation)
	if err != nil {
		return nil, err
	}
	source.environments = *environments
	source.unreported = make(map[string]bool, len(fresh))
	source.s.Machines = maps.Clone(source.s.Machines)
	for key, m := range source.s.Machines {
		copy := *m
		copy.LastSeen = fresh[key].lastSeen
		if fresh[key].unreported {
			source.unreported[key] = true
		}
		l := ledgers[key]
		if m.HostHealth != nil {
			health := *m.HostHealth
			health.delivery = l.healthDelivery
			copy.HostHealth = &health
		}
		copy.toolInventory = l.toolInventory
		copy.cpuLedger = l.cpuLedger
		copy.cpuCapacityBeforeControl = l.cpuCapacityBeforeControl
		copy.MemoryShadow, copy.ramOwners = l.memoryShadow, l.ramOwners
		copy.deviceReservationDebtGB = l.deviceReservationDebtGB
		copy.hostReservationDebtGB = l.hostReservationDebtGB
		copy.hostMemoryIdleBurstGB, copy.hostMemoryAllowanceActive = l.hostMemoryIdleBurstGB, l.hostMemoryAllowanceActive
		copy.hostRAMGateSeen = l.hostRAMGateSeen
		source.s.Machines[key] = &copy
	}
	return source, nil
}
