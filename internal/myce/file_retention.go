package myce

import (
	"context"
	"errors"
	"log"
	"maps"
	"time"
)

// Finished jobs' files are kept for 3 days, then reclaimed (MY-47). An explicit
// zero keeps every file.
const DefaultFileRetention = 72 * time.Hour

// Stored on job records by the previous release's collector. Kept so either
// release reads the other's records; this release no longer writes it.
type FileReclamation struct {
	Pending                  []string `json:"pending,omitempty"`
	LegacyCheckpointsExpired bool     `json:"legacy_checkpoints_expired,omitempty"`
}

// FileInputClaim is the previous release's per-upload record, still read
// from the queue database. This release issues no stored claims.
type FileInputClaim struct {
	ID           string    `json:"id"`
	Project      string    `json:"project"`
	Class        string    `json:"class,omitempty"`
	File         FileRef   `json:"file"`
	At           time.Time `json:"at"`
	LastIssuedAt time.Time `json:"last_issued_at,omitzero"`
	Allocated    bool      `json:"allocated,omitempty"`
	SettledAt    time.Time `json:"settled_at,omitempty"`
	Released     bool      `json:"released,omitempty"`
}

func (c FileInputClaim) lastIssuance() time.Time {
	if c.LastIssuedAt.After(c.At) {
		return c.LastIssuedAt
	}
	return c.At
}

// Install a new claim map. The undo journal and committed read view keep
// their own immutable generation.
func (q *Queue) replaceInputClaims(claims map[string]FileInputClaim, changed ...string) {
	q.s.FileInputClaims = claims
	if q.records != nil && q.records.updating {
		q.records.editingInputClaims = true
	}
	q.fileInputClaimsJSON = nil
	q.fileInputClaimsRevision++
	if !q.inputClaimRows || q.records == nil || !q.records.updating || len(changed) == 0 {
		return
	}
	if q.records.inputClaims == nil {
		q.records.inputClaims = make(map[string]struct{}, len(changed))
	}
	for _, id := range changed {
		q.records.inputClaims[id] = struct{}{}
	}
}

// Clone once on the first edit so other transactions can borrow the
// original map for rollback.
func (q *Queue) editInputClaims(id string) map[string]FileInputClaim {
	if q.records == nil || !q.records.updating || !q.records.editingInputClaims {
		claims := maps.Clone(q.s.FileInputClaims)
		if claims == nil {
			claims = map[string]FileInputClaim{}
		}
		q.replaceInputClaims(claims, id)
	} else {
		q.replaceInputClaims(q.s.FileInputClaims, id)
	}
	return q.s.FileInputClaims
}

func (q *Queue) forgetFileInputClaims(hash string, before time.Time) {
	for id, claim := range q.s.FileInputClaims {
		if (hash == "" || claim.File.SHA256 == hash) && !claim.lastIssuance().After(before) {
			delete(q.editInputClaims(id), id)
		}
	}
}

// The previous release's publication-grace record, kept in queue state.
type filePublicationSample struct {
	At    time.Time     `json:"at"`
	Delay time.Duration `json:"delay"`
}

type filePublicationTimings struct {
	MeasuredSince time.Time               `json:"measured_since"`
	LegacyGrace   time.Duration           `json:"legacy_grace"`
	Peaks         []filePublicationSample `json:"peaks"`
}

// RecoveredResult is a previous release's recovered-result record, kept on job
// records so either release reads the other's state. Nothing keeps its files.
type RecoveredResult struct {
	RecoveryRequest
	ResultID       string    `json:"result_id"`
	Kind           string    `json:"kind"`
	RecoveredBy    string    `json:"recovered_by"`
	RecoveredAt    time.Time `json:"recovered_at"`
	ExpiresAt      time.Time `json:"expires_at"`
	ManifestSHA256 string    `json:"manifest_sha256"`
}

type RecoveryRequest struct {
	Execution
	Machine     string         `json:"machine"`
	Session     string         `json:"session"`
	Key         string         `json:"key"`
	RequestedBy string         `json:"requested_by"`
	Source      RecoverySource `json:"source"`
	Reason      string         `json:"reason"`
	Files       FileManifest   `json:"files"`
}

type RecoverySource struct {
	Kind     string `json:"kind"`
	Location string `json:"location"`
}

// FileCapacityEvidence is what a previous-release worker may still attach to
// an output failure. The queue accepts it and keeps none of it.
type FileCapacityEvidence struct {
	Bound                   string    `json:"bound,omitempty"`
	StoreLimitBytes         *uint64   `json:"store_limit_bytes,omitempty"`
	StoredBytes             *uint64   `json:"stored_bytes,omitempty"`
	ObservedAt              time.Time `json:"observed_at"`
	JobID                   string    `json:"job_id,omitempty"`
	Attempt                 int       `json:"attempt"`
	RequestID               string    `json:"request_id"`
	Production              bool      `json:"production"`
	Identified              *bool     `json:"identified,omitempty"`
	NeedBytes               uint64    `json:"need_bytes"`
	GrowthBytes             uint64    `json:"growth_bytes"`
	AvailableBytes          uint64    `json:"available_bytes"`
	FreeBytes               uint64    `json:"free_bytes"`
	UploadCommitmentBytes   *uint64   `json:"upload_commitment_bytes,omitempty"`
	StoreFreeBytes          *uint64   `json:"store_free_bytes,omitempty"`
	VolumeFreeBytes         *uint64   `json:"volume_free_bytes,omitempty"`
	DiskFreeBytes           *uint64   `json:"disk_free_bytes,omitempty"`
	DiskFloorBytes          *uint64   `json:"disk_floor_bytes,omitempty"`
	ProductionReserveBytes  uint64    `json:"production_reserve_bytes"`
	ProductionWithheldBytes uint64    `json:"production_withheld_bytes"`
	ProjectWithheldBytes    uint64    `json:"project_withheld_bytes"`
}

// One expiry per pass keeps equal-deadline waves from holding q.mu.
const fileReclaimBatch = 1

// FileKeepingReference names what keeps a stored file.
type FileKeepingReference struct {
	Kind    string `json:"kind"`
	JobID   string `json:"job_id,omitempty"`
	Project string `json:"project,omitempty"`
	Name    string `json:"name,omitempty"`
}

func (q *Queue) ConfigureFileRetention(age time.Duration) error {
	if age < 0 {
		return errors.New("file-retention must be nonnegative")
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	q.fileRetention = age
	if q.records != nil {
		q.rebuildRecords()
	}
	q.republishReads()
	return nil
}

func resultExpired() *HTTPError {
	return &HTTPError{Status: 410, Code: "result_expired", Message: rejectionMessages["result_expired"]}
}

func isResultExpired(err error) bool {
	var he *HTTPError
	return errors.As(err, &he) && he.Status == 410 && he.Code == "result_expired"
}

// Called in the ordinary queue transaction. Expiry is durable, including keyed
// answers; increasing retention later cannot restore deleted bytes.
func (q *Queue) maintainFileExpiry() {
	now := q.clock.Now()
	if q.records == nil {
		q.rebuildRecords()
	}
	for _, id := range q.records.files.due(now) {
		q.expireJobFiles(id, now)
	}
}

func (q *Queue) expireJobFiles(id string, now time.Time) {
	j := q.s.Jobs[id]
	if j == nil || !terminal(j.State) || !hasJobFiles(j) || recoverableFailedCheckpoint(j) {
		return
	}
	if checkpointMirrorsPending(j) || j.Spec.localFirst() && attemptReleasePending(j) {
		return
	}
	retention := q.jobFileRetention(j)
	if retention == 0 {
		return
	}
	if j.FinishedAt != nil && now.Before(j.FinishedAt.Add(retention)) {
		// A policy change can leave an early index entry; keep the real deadline.
		q.records.files.set(id, j.FinishedAt.Add(retention))
		return
	}
	j = q.touchJob(id)
	// Some historical terminal paths did not stamp FinishedAt. Start their
	// window when first observed, rather than guessing from submission time.
	if j.FinishedAt == nil {
		ended := now
		j.FinishedAt = &ended
	}
	j.FilesExpired = !now.Before(j.FinishedAt.Add(retention))
}

// Validates a project's optional file_retention policy.
func parseProjectFileRetention(v string) (time.Duration, error) {
	if v == "" {
		return 0, nil
	}
	d, err := time.ParseDuration(v)
	if err != nil || d <= 0 {
		return 0, errors.New("project file_retention must be a positive duration such as 72h")
	}
	return d, nil
}

// Caller holds q.mu. A project's policy can only shorten the queue-wide window.
// Local checkpoint jobs keep at least the checkpoint grace.
func (q *Queue) jobFileRetention(j *Job) time.Duration {
	r := q.fileRetention
	if p, _ := parseProjectFileRetention(q.s.Policies[j.Spec.Project].FileRetention); p > 0 && (r == 0 || p < r) {
		r = p
	}
	if r > 0 && j.Spec.localFirst() {
		r = max(r, q.expiryGrace())
	}
	return r
}

// Caller holds q.mu. Zero means no deadline.
func (q *Queue) fileExpiryDeadline(j *Job) time.Time {
	if recoverableFailedCheckpoint(j) {
		return time.Time{}
	}
	return q.jobFileRetentionDeadline(j)
}

// A pending mirror or an unreleased attempt keeps files past the finish.
func (q *Queue) jobFileRetentionDeadline(j *Job) time.Time {
	age := q.jobFileRetention(j)
	switch {
	case age == 0 || !terminal(j.State) || !hasJobFiles(j) || j.FilesExpired || checkpointMirrorsPending(j) ||
		j.Spec.localFirst() && attemptReleasePending(j):
		return time.Time{}
	case j.FinishedAt == nil:
		return q.clock.Now()
	}
	return j.FinishedAt.Add(age)
}

// Runs under q.mu after a committed project-policy change. Re-derives expiry
// deadlines only for projects whose file_retention changed.
func (q *Queue) reindexProjectFileDeadlines(previous map[string]ProjectPolicy) {
	if q.records == nil {
		return
	}
	changed := map[string]bool{}
	for name, p := range q.s.Policies {
		changed[name] = changed[name] || previous[name].FileRetention != p.FileRetention
	}
	for name, p := range previous {
		changed[name] = changed[name] || q.s.Policies[name].FileRetention != p.FileRetention
	}
	for id, j := range q.s.Jobs {
		if j != nil && changed[j.Spec.Project] {
			q.records.files.set(id, q.fileExpiryDeadline(j))
		}
	}
}

func hasJobFiles(j *Job) bool {
	for _, files := range jobFileManifests(j) {
		if len(files) > 0 {
			return true
		}
	}
	return false
}

type fileReferenceFlags uint8

const (
	fileReferenced fileReferenceFlags = 1 << iota
	fileExpired
	fileKept
)

// q.mu held. Each digest a record names is reported with fileKept while its
// record still needs it, or fileExpired once its retention has ended.
func (q *Queue) visitFileReferences(note func(FileRef, fileReferenceFlags, FileKeepingReference), subset ...map[string]*Job) {
	owner := FileKeepingReference{}
	keep := func(kind string, files FileManifest) {
		for name, ref := range files {
			r := owner
			r.Kind, r.Name = kind, name
			note(ref, fileKept|fileReferenced, r)
		}
	}
	expire := func(files FileManifest) {
		for _, ref := range files {
			note(ref, fileExpired|fileReferenced, FileKeepingReference{})
		}
	}
	bundle := func(ref *FileRef) {
		if ref != nil {
			keep("extension_environment_bundle", FileManifest{"bundle": *ref})
		}
	}
	recipe := func(r EnvironmentRecipe) {
		keep("environment_asset", r.Assets)
		bundle(r.FilesRef)
	}
	extension := func(e Extension) {
		keep("extension_asset", e.Assets)
		bundle(e.FilesRef)
		for _, v := range e.Variants {
			for _, r := range v.Environments {
				recipe(r)
			}
		}
	}
	var custody *Queue
	job := func(j *Job) {
		if j == nil {
			return
		}
		owner = FileKeepingReference{JobID: j.ID, Project: j.Spec.Project}
		mirroring := checkpointMirrorsPending(j)
		if mirroring || j.Spec.localFirst() && attemptReleasePending(j) {
			keep("pending_delivery", j.OutputRefs)
		}
		expired := terminal(j.State) && j.FilesExpired && !mirroring
		if expired {
			if custody == nil {
				custody = q.cancellationObservation()
			}
			expired = !custody.jobReleasePending(j)
		}
		if expired {
			visitJobFileManifests(j, func(_ string, files FileManifest) { expire(files) })
		} else {
			visitJobFileManifests(j, keep)
		}
		for _, mirror := range j.CheckpointMirrors {
			if mirror.Delivery.State == "verified" && j.Spec.localFiles() {
				expire(mirror.Checkpoint.Files)
			}
		}
		bestAttempt, _ := bestFileCheckpointAttempt(j)
		for attempt, save := range j.FileCheckpoints {
			if expired {
				expire(save.Files)
			} else if attempt == bestAttempt || !j.Spec.localFiles() || verifiedFileGenerationMirror(j, save) == nil {
				keep("checkpoint", save.Files)
			}
		}
		if j.ResumeFiles != nil && !expired {
			keep("resume_checkpoint", j.ResumeFiles.Files)
		}
		for _, e := range j.Extensions {
			extension(e)
		}
		for _, r := range j.EnvironmentRecipes {
			recipe(r)
		}
		for _, recipes := range j.SidecarEnvironmentRecipes {
			for _, r := range recipes {
				recipe(r)
			}
		}
	}
	jobs := q.s.Jobs
	if len(subset) > 0 {
		jobs = subset[0]
	}
	for _, j := range jobs {
		job(j)
	}
	if len(subset) > 0 {
		return
	}
	for _, record := range q.s.Submissions {
		// A pruned answer keeps its spec for replay, never its files.
		if record.Job != nil && !record.FileCustodyPruned && jobs[record.Job.ID] == nil {
			job(record.Job)
		}
	}
	owner = FileKeepingReference{}
	for _, e := range q.s.Extensions {
		extension(e)
	}
	for _, recipes := range q.environments.Environments {
		for _, r := range recipes {
			recipe(r)
		}
	}
}

// q.mu held. referenced holds every digest a record names.
func (q *Queue) collectDurableFileReferences(report func(FileRef, FileKeepingReference), subset ...map[string]*Job) (referenced map[string]bool) {
	referenced = map[string]bool{}
	q.visitFileReferences(func(ref FileRef, flags fileReferenceFlags, owner FileKeepingReference) {
		referenced[ref.SHA256] = true
		if flags&fileKept != 0 && report != nil {
			report(ref, owner)
		}
	}, subset...)
	return referenced
}

// keptFiles is the set of digests some record still needs, read under q.mu.
func (q *Queue) keptFiles() map[string]bool {
	kept := map[string]bool{}
	q.visitFileReferences(func(ref FileRef, flags fileReferenceFlags, _ FileKeepingReference) {
		if flags&fileKept != 0 {
			kept[ref.SHA256] = true
		}
	})
	return kept
}

// expiredBlob reports a digest that only expired records name: a reader
// gets result_expired rather than not found.
func (q *Queue) expiredBlob(hash string) bool {
	q.mu.RLock()
	defer q.mu.RUnlock()
	var flags fileReferenceFlags
	q.visitFileReferences(func(ref FileRef, f fileReferenceFlags, _ FileKeepingReference) {
		if ref.SHA256 == hash {
			flags |= f
		}
	})
	return flags&(fileExpired|fileKept) == fileExpired
}

// Both real ticks and fast-forwarded dev time use this order so a job row
// cannot disappear before its file and log retention decisions are recorded.
func (q *Queue) sweepQueueFiles(ctx context.Context, filesAvailable bool) error {
	err := q.pruneBatchLogs(ctx)
	if filesAvailable {
		err = errors.Join(err, q.sweepFileStore(ctx))
	}
	return errors.Join(err, q.pruneJobHistory(ctx))
}

// sweepFileStore frees stored bytes nothing keeps once retention allows. The
// reference walk runs under a read lock; the store's I/O runs outside q.mu,
// and each candidate is checked again against references committed since.
// In a shared queue only the current turn holder sweeps.
//
// A sweep walks the whole store, which took 80–93 s on a network share
// (#2144). Retention is measured in days, so the sweep runs at most 1% of the
// time: the next one waits 100 times the last one's measured walk.
func (q *Queue) sweepFileStore(ctx context.Context) error {
	if !q.fileCollection.TryLock() {
		return nil
	}
	defer q.fileCollection.Unlock()
	q.mu.RLock()
	store, retention := q.files, q.fileRetention
	q.mu.RUnlock()
	if store == nil || q.clock.Now().Before(store.sweepAt) || !q.sharedTurnCurrent(ctx) {
		return nil
	}
	started := q.clock.Now()
	defer func() {
		store.sweepCost = q.clock.Now().Sub(started)
		store.sweepAt = q.clock.Now().Add(100 * store.sweepCost)
	}()
	q.mu.RLock()
	kept, revision := q.keptFiles(), q.fileReferenceRevision
	q.mu.RUnlock()
	if err := q.trimRetiredModelCache(ctx, q.retiredModelCache, kept, revision); err != nil {
		log.Printf("retired model cache trim deferred error=%q", err)
	}
	live := func(hash string) bool {
		q.mu.RLock()
		defer q.mu.RUnlock()
		if q.fileReferenceRevision != revision {
			kept, revision = q.keptFiles(), q.fileReferenceRevision
		}
		return kept[hash]
	}
	err := store.recount(func() (uint64, error) {
		_, stored, err := store.Sweep(ctx, retention, live)
		return stored, err
	})
	if err != nil {
		log.Printf("file retention deferred error=%q; retrying next tick", err)
	}
	// The previous release's claim records keep nothing now; they drain once
	// retention has passed since their issue.
	q.mu.RLock()
	stale := false
	cutoff := q.clock.Now().Add(-retention)
	for _, claim := range q.s.FileInputClaims {
		stale = stale || !claim.lastIssuance().After(cutoff)
	}
	q.mu.RUnlock()
	if stale && retention > 0 {
		if err := q.updateRequest(ctx, func() error { q.forgetFileInputClaims("", cutoff); return nil }); err != nil && !errors.Is(err, errSharedTurn) {
			log.Printf("file claim expiry deferred error=%q", err)
		}
	}
	return nil
}

// sharedTurnCurrent reports whether this queue still holds the routable shared
// turn, so its state is the committed state. A single queue always does.
func (q *Queue) sharedTurnCurrent(ctx context.Context) bool {
	w := q.sharedWriter
	if w == nil {
		return true
	}
	if w.disabled.Load() {
		return false
	}
	call, cancel := context.WithTimeout(ctx, w.timeout)
	defer cancel()
	t, err := w.authority.current(call)
	return err == nil && t.ready && sameSharedTurn(t, w.turn) && !w.disabled.Load()
}
