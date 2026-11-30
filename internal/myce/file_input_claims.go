package myce

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"os"
	"path/filepath"
	"sync/atomic"
	"time"

	tus "github.com/tus/tusd/v2/pkg/handler"
)

// A queue-issued claim binds a pre-submission transfer to its project and exact
// bytes. The fleet still authenticates one operator, not separate project users.
type FileInputClaim struct {
	ID           string              `json:"id"`
	Project      string              `json:"project"`
	Class        string              `json:"class,omitempty"`
	File         FileRef             `json:"file"`
	At           time.Time           `json:"at"`
	LastIssuedAt time.Time           `json:"last_issued_at,omitzero"`
	Allocated    bool                `json:"allocated,omitempty"`
	SettledAt    time.Time           `json:"settled_at,omitempty"`
	Released     bool                `json:"released,omitempty"`
	RetryPin     *fileRetryPinRecord `json:"retry_pin,omitempty"`
}

// Rollback and reopen round-trip timestamps through JSON. Compare instants,
// not time.Time's location pointers or process-local monotonic readings.
func (c FileInputClaim) equal(other FileInputClaim) bool {
	return c.sameIdentity(other) && c.Allocated == other.Allocated && c.Released == other.Released &&
		c.LastIssuedAt.Equal(other.LastIssuedAt) && c.SettledAt.Equal(other.SettledAt)
}

func (c FileInputClaim) sameIdentity(other FileInputClaim) bool {
	return c.ID == other.ID && c.Project == other.Project && c.Class == other.Class &&
		c.File == other.File && c.At.Equal(other.At)
}

func (c FileInputClaim) lastIssuance() time.Time {
	if c.LastIssuedAt.After(c.At) {
		return c.LastIssuedAt
	}
	return c.At
}

type fileInputClaimKey struct{}
type fileDeclaredOutputKey struct{}

func (q *Queue) inputClaimsRequired() bool {
	for _, p := range q.s.Policies {
		if p.MaxRetainedFileBytes > 0 || p.MaxAddedFileBytes24h > 0 || p.ReservedFileBytes > 0 {
			return true
		}
	}
	return false
}

func (q *Queue) claimFileInput(ctx context.Context, s Spec, ref FileRef) (FileInputClaim, error) {
	var out FileInputClaim
	if !validFileProject(s.Project) {
		return out, errors.New("input claim requires project")
	}
	if err := ref.validate(); err != nil {
		return out, err
	}
	// Serialize receipt issuance with removal of the matching interrupted upload.
	if err := lockUploadContext(ctx, q.fileLifecycle.RLock, q.fileLifecycle.RUnlock); err != nil {
		return out, err
	}
	defer q.fileLifecycle.RUnlock()
	ctx = context.WithValue(ctx, writerTurnClassKey{}, writerSubmission)
	for {
		unlock, err := q.lockUploadRead(ctx)
		if err != nil {
			return out, err
		}
		claims, revision := q.s.FileInputClaims, q.fileInputClaimsRevision
		defaultClass := q.s.Policies[s.Project].DefaultCallPriority
		unlock()
		candidate := s
		if candidate.Class == "" {
			candidate.Class = defaultClass
		}
		if err := normalizeJobClass(&candidate); err != nil {
			return out, err
		}
		cutoff := q.clock.Now().Add(-fileStoreQuotaWindow)
		var expired []string
		var matching FileInputClaim
		for id, claim := range claims {
			if claim.Released {
				if !claim.SettledAt.After(cutoff) {
					expired = append(expired, id)
				}
				continue
			}
			if claim.Project == candidate.Project && claim.Class == candidate.Class && claim.File == ref {
				matching = claim
			}
		}
		var next map[string]FileInputClaim
		if matching.ID == "" || matching.SettledAt.IsZero() || len(expired) > 0 {
			next = copyInputClaims(claims)
			for _, id := range expired {
				delete(next, id)
			}
		}
		id := matching.ID
		if id == "" {
			id = ID()
		}
		timing := &queueUpdateTiming{}
		err = q.updateUploadRequest(ctx, func() error {
			if q.fileInputClaimsRevision != revision || s.Class == "" && q.s.Policies[s.Project].DefaultCallPriority != defaultClass {
				return errInputClaimsChanged
			}
			now := q.clock.Now()
			if len(expired) > 0 {
				q.replaceInputClaims(next, expired...)
			}
			// Settlement transferred quota attribution to the job. Reuse the
			// receipt because concurrent uploads may still hold it.
			if matching.ID != "" {
				if matching.SettledAt.IsZero() && now.After(matching.lastIssuance()) {
					matching.LastIssuedAt = now
					next[id] = matching
					q.replaceInputClaims(next, id)
				}
				out = matching
				return nil
			}
			if err := q.submissionFileQuotaRefusal(candidate, FileManifest{"input": ref}, 0, timing); err != nil {
				return err
			}
			out = FileInputClaim{ID: id, Project: candidate.Project, Class: candidate.Class, File: ref, At: now}
			next[id] = out
			q.replaceInputClaims(next, id)
			return nil
		}, timing)
		if err != errInputClaimsChanged {
			return out, err
		}
	}
}

var errInputClaimsChanged = errors.New("input claims changed during preparation")

func copyInputClaims(claims map[string]FileInputClaim) map[string]FileInputClaim {
	if claims == nil {
		return map[string]FileInputClaim{}
	}
	return maps.Clone(claims)
}

// Install the owned map after rechecking its revision under q.mu. The undo
// journal and committed read view retain their own immutable generation.
func (q *Queue) replaceInputClaims(claims map[string]FileInputClaim, changed ...string) {
	q.s.FileInputClaims = claims
	if q.records != nil && q.records.updating {
		q.records.editingInputClaims = true
	}
	q.fileInputClaimsJSON = nil
	q.fileInputClaimsRevision++
	q.journalInputClaims(changed...)
}

func (q *Queue) journalInputClaims(ids ...string) {
	if !q.inputClaimRows || q.records == nil || !q.records.updating || len(ids) == 0 {
		return
	}
	if q.records.inputClaims == nil {
		q.records.inputClaims = make(map[string]struct{}, len(ids))
	}
	for _, id := range ids {
		q.records.inputClaims[id] = struct{}{}
	}
}

// Open removes the legacy field and writes the individual claims in its first
// transaction, before serving requests. A failed write leaves the old format.
func (q *Queue) migrateInputClaimRows() {
	if !q.inputClaimRows {
		return
	}
	for id := range q.s.FileInputClaims {
		if q.persisted[inputClaimRowPrefix+id] == nil {
			q.journalInputClaims(id)
		}
	}
}

func inputClaimError() error {
	return &HTTPError{Status: http.StatusConflict, Code: "file_input_claim_required", Message: "input upload requires a queue-issued claim for this project and file; use a current submit/profile client or POST /api/files/input-claims before uploading"}
}

// Clone once on the first edit so unrelated transactions can borrow the
// original map for rollback. Every write invalidates the prepared encoding.
func (q *Queue) editInputClaims(id string) map[string]FileInputClaim {
	if q.records == nil || !q.records.updating || !q.records.editingInputClaims {
		q.replaceInputClaims(copyInputClaims(q.s.FileInputClaims), id)
	} else {
		q.fileInputClaimsJSON = nil
		q.fileInputClaimsRevision++
		q.journalInputClaims(id)
	}
	return q.s.FileInputClaims
}

func (q *Queue) forgetFileInputClaims(hash string, before time.Time) {
	for id, claim := range q.s.FileInputClaims {
		if !retryPinClaim(id) && !claim.Released && claim.File.SHA256 == hash && !claim.lastIssuance().After(before) {
			delete(q.editInputClaims(id), id)
		}
	}
}

// Caller holds q.mu. Snapshot the receipts separately from committed file
// references so an idle, unpublished transfer can release its quota charge.
func (q *Queue) unsettledInputClaims() map[string][]FileInputClaim {
	claims := map[string][]FileInputClaim{}
	for _, claim := range q.s.FileInputClaims {
		if claim.SettledAt.IsZero() && !retryPinClaim(claim.ID) {
			hash := claim.File.SHA256
			claims[hash] = append(claims[hash], claim)
		}
	}
	return claims
}

func allocatedInputClaim(claims []FileInputClaim, size int64) bool {
	for _, claim := range claims {
		if claim.Allocated && claim.File.SizeBytes == size {
			return true
		}
	}
	return false
}

// No disk work: the immutable server record, never a mutable project header,
// controls quota attribution and resume. Call before opening a transfer.
func (q *Queue) inputClaimContext(ctx context.Context, ref FileRef, allocate bool) (context.Context, error) {
	id, _ := ctx.Value(fileInputClaimKey{}).(string)
	if err := lockUploadContext(ctx, q.mu.RLock, q.mu.RUnlock); err != nil {
		return ctx, err
	}
	claim, found := q.s.FileInputClaims[id]
	required := q.inputClaimsRequired()
	if _, ok := ctx.Value(fileStoreAttemptKey{}).(fileStoreAttempt); ok {
		required = false
	}
	valid := found && !retryPinClaim(id) && !claim.Released && (ref.SHA256 == "" || claim.File == ref || ref.SizeBytes == -1 && claim.File.SHA256 == ref.SHA256)
	declaredOutput := false
	if ctx.Value(fileStoreOrdinaryKey{}) != nil {
		required = false
	}
	// Legacy async workers declare immutable output identities before transfer.
	// Keep this completed-output route outside input quota/claim admission.
	if id == "" && required {
		for _, j := range q.liveJobs() {
			if terminal(j.State) || cancelled(j) || j.OutputAdmissionPending {
				continue
			}
			for _, pending := range j.PendingOutputRefs {
				if pending.SHA256 == ref.SHA256 && (ref.SizeBytes == -1 || pending == ref) {
					required = false
					declaredOutput = true
				}
			}
		}
	}
	q.mu.RUnlock()
	if id == "" {
		if required {
			return ctx, inputClaimError()
		}
		if declaredOutput {
			ctx = context.WithValue(ctx, fileDeclaredOutputKey{}, true)
		}
		return ctx, nil
	}
	if !valid {
		return ctx, inputClaimError()
	}
	if s, ok := ctx.Value(fileStoreSubmissionKey{}).(Spec); ok && (s.Project != claim.Project || s.Class != "" && s.Class != claim.Class) {
		return ctx, inputClaimError()
	}
	if allocate && !claim.Allocated {
		if err := q.updateUploadRequest(ctx, func() error {
			current, ok := q.s.FileInputClaims[id]
			if ok && !current.Released && (current.Allocated || !current.SettledAt.IsZero()) {
				return nil
			}
			if !ok || current.Released || !current.sameIdentity(claim) {
				return inputClaimError()
			}
			current.Allocated = true
			q.editInputClaims(id)[id] = current
			return nil
		}, nil); err != nil {
			return ctx, err
		}
	}
	return context.WithValue(ctx, fileStoreSubmissionKey{}, Spec{Project: claim.Project, Class: claim.Class}), nil
}

// q.mu held.
func (q *Queue) visitFileInputClaimKeepers(visit func(FileInputClaim, FileKeepingReference)) {
	for _, claim := range q.s.FileInputClaims {
		if claim.SettledAt.IsZero() && !retryPinClaim(claim.ID) {
			visit(claim, FileKeepingReference{Kind: "input_claim", Name: claim.ID, Project: claim.Project})
		}
	}
}

func (q *Queue) noteInputClaimFacts(f *projectFileFacts, project string) {
	for _, claim := range q.s.FileInputClaims {
		if retryPinClaim(claim.ID) || project != "" && claim.Project != project {
			continue
		}
		if claim.SettledAt.IsZero() || claim.Released {
			fact := projectFileFact{project: claim.Project, hash: claim.File.SHA256, size: uint64(claim.File.SizeBytes), at: claim.At}
			f.added = append(f.added, fact)
			if !claim.Released {
				f.retained = append(f.retained, fact)
			}
		}
	}
}

// Scan the immutable claim generation once, regardless of the manifest size.
// A reused receipt already transferred attribution to ordinary job references.
func prepareInputClaimSettlement(claims map[string]FileInputClaim, project string, files map[FileRef]bool) (map[string]FileInputClaim, []string) {
	var ids []string
	if len(files) == 0 {
		return nil, nil
	}
	for id, claim := range claims {
		if !claim.Released && claim.SettledAt.IsZero() && claim.Project == project && files[claim.File] {
			ids = append(ids, id)
		}
	}
	if len(ids) == 0 {
		return nil, nil
	}
	return copyInputClaims(claims), ids
}

// The job's ordinary reference now carries attribution and retention. Record
// the first settlement in the same transaction as submission.
func (q *Queue) settleFileInputClaims(next map[string]FileInputClaim, ids []string) {
	if len(ids) == 0 {
		return
	}
	now := q.clock.Now()
	var delay time.Duration
	for _, id := range ids {
		claim := next[id]
		delay = max(delay, now.Sub(claim.At))
		claim.SettledAt = now
		next[id] = claim
	}
	q.replaceInputClaims(next, ids...)
	if delay > 0 {
		q.recordPublicationTiming(now, delay)
	}
}

type FileInputClaimRelease struct {
	Project      string `json:"project"`
	ClaimID      string `json:"claim_id"`
	AcceptExpiry bool   `json:"accept_expiry"`
}

type FileInputClaimReleaseResult struct {
	ClaimID    string    `json:"claim_id"`
	ReleasedAt time.Time `json:"released_at"`
}

// Queue custody needed to decide whether release must inspect a legacy upload.
// Caller holds q.mu.
func (q *Queue) inputClaimNeedsLegacyCustody(claim FileInputClaim) bool {
	_, marked := q.jobUploadMarker(claim.File.SHA256)
	_, bundle := q.s.BundleUploads[claim.File.SHA256]
	return claim.Allocated && !marked && !bundle
}

const claimReleaseAgeElapsed = "idle_windows_elapsed"

// Both windows must elapse from the same last activity. The latest deadline
// uses the grace applicable to that activity at the time of evaluation.
func (a filePublicationAge) inputClaimReleaseAge(lastActivity time.Time) (reason string, eligibleAt time.Time) {
	if a.retention == 0 {
		return "idle_release_disabled", time.Time{}
	}
	eligibleAt = lastActivity.Add(max(a.retention, a.grace(lastActivity)))
	switch {
	case a.interruptedUploadIdle(lastActivity, nil):
		return claimReleaseAgeElapsed, eligibleAt
	case lastActivity.After(a.now.Add(-a.retention)):
		return "upload_idle_window", eligibleAt
	default:
		return "publication_grace", eligibleAt
	}
}

func (q *Queue) ReleaseFileInputClaim(ctx context.Context, req FileInputClaimRelease) (FileInputClaimReleaseResult, error) {
	var result FileInputClaimReleaseResult
	if !validFileProject(req.Project) || req.ClaimID == "" || !req.AcceptExpiry {
		return result, fileReleaseInvalid("claim release requires a project, one claim ID and explicit acceptance")
	}
	unlock := requestReadLock(ctx, &q.mu)
	claim, found := q.s.FileInputClaims[req.ClaimID]
	store := q.files
	needsLegacy := q.inputClaimNeedsLegacyCustody(claim)
	unlock()
	if !found || claim.Project != req.Project {
		return result, fileReleaseInvalid("claim is unavailable or belongs to another project")
	}
	if claim.Released {
		return FileInputClaimReleaseResult{claim.ID, claim.SettledAt}, nil
	}
	if !claim.SettledAt.IsZero() {
		return result, fileReleaseError("file_release_protected", "claim settled into a job; release the finished job")
	}
	if store == nil {
		return result, &HTTPError{Status: http.StatusServiceUnavailable, Code: "file_store_unavailable", Message: "queue file store inventory unavailable"}
	}
	// Bracket the observation with nonblocking exclusive checks. An active
	// transfer prevents either check; a transfer that finishes during the
	// observation marks its digest before dropping its shared fence.
	if !q.fileLifecycle.TryLock() {
		return result, fileReleaseError("file_release_busy", "file publication is active; retry claim release")
	}
	changed := new(atomic.Bool)
	hash := claim.File.SHA256
	_, probing := store.claimReleaseObservations.LoadOrStore(hash, changed)
	q.fileLifecycle.Unlock()
	if probing {
		return result, fileReleaseError("file_release_busy", "input transfer activity is being inspected; retry claim release")
	}
	defer store.claimReleaseObservations.Delete(hash)
	payload, err := store.observeClaimPayload(claim.File)
	if err != nil {
		return result, fileReleaseError("file_release_busy", "cannot read input transfer activity; retry claim release")
	}
	// A legacy queue sometimes lost the upload marker. Preserve ordinary idle
	// collection authority only for an exact legacy partial transfer. A claim
	// reusing unmarked published content cannot authorize collecting it.
	markPartial := false
	if needsLegacy {
		var err error
		markPartial, err = store.legacyPartialInput(ctx, claim.File)
		if err != nil {
			return result, fileReleaseError("file_release_busy", "cannot read input transfer custody; retry claim release")
		}
	}
	if !q.fileLifecycle.TryLock() {
		return result, fileReleaseError("file_release_busy", "file publication is active; retry claim release")
	}
	defer q.fileLifecycle.Unlock()
	err = q.updateRequest(ctx, func() error {
		current, found := q.s.FileInputClaims[req.ClaimID]
		if q.files != store || !found || !current.equal(claim) || q.inputClaimNeedsLegacyCustody(current) != needsLegacy || changed.Load() {
			return fileReleaseError("file_release_stale", "claim custody changed; inspect holdings again")
		}
		// The configured interrupted-upload idle window and measured
		// upload-to-submission grace both have to elapse. Lifecycle exclusion
		// alone would cover each request but miss the gaps between them.
		if reason, _ := q.filePublicationAge(q.clock.Now()).inputClaimReleaseAge(payload.lastActivity(claim)); reason != claimReleaseAgeElapsed {
			return fileReleaseError("file_release_protected", "input claim is within the upload idle window or publication grace")
		}
		if markPartial {
			if _, marked := q.jobUploadMarker(claim.File.SHA256); !marked {
				if q.s.JobInputUploads == nil {
					q.s.JobInputUploads = map[string]time.Time{}
				}
				q.s.JobInputUploads[claim.File.SHA256] = time.Time{}
			}
		}
		claim.SettledAt, claim.Released = q.clock.Now(), true
		q.editInputClaims(claim.ID)[claim.ID] = claim
		result = FileInputClaimReleaseResult{claim.ID, claim.SettledAt}
		return nil
	}, nil)
	return result, err
}

type claimPayloadObservation struct {
	payload storedPayload
	present bool
	latest  time.Time
}

func (p claimPayloadObservation) lastActivity(claim FileInputClaim) time.Time {
	if issued := claim.lastIssuance(); issued.After(p.latest) {
		return issued
	}
	return p.latest
}

// Neither the blob nor tus HEAD path is observational. Read metadata directly
// and look for the blob last, since publication links it before removing the
// upload paths. A release validates the observation before acting on it.
func (s *FileStore) observeClaimPayload(ref FileRef) (claimPayloadObservation, error) {
	var out claimPayloadObservation
	if err := ref.validate(); err != nil {
		return out, err
	}
	upload := filepath.Join(s.root, "uploads", ref.SHA256)
	for i, path := range []string{upload + ".info", upload, s.blob(ref)} {
		st, err := s.statClaimPayload(path)
		if os.IsNotExist(err) {
			continue
		}
		if err != nil {
			return out, err
		}
		if !st.Mode().IsRegular() {
			return out, errors.New("invalid input claim payload")
		}
		if st.ModTime().After(out.latest) {
			out.latest = st.ModTime()
		}
		if i != 0 {
			out.payload = storedPayload{size: uint64(st.Size()), upload: i == 1}
			out.present = true
		}
	}
	return out, nil
}

func (s *FileStore) statClaimPayload(path string) (os.FileInfo, error) {
	if s.claimLstat != nil {
		return s.claimLstat(path)
	}
	return os.Lstat(path)
}

func (s *FileStore) legacyPartialInput(ctx context.Context, ref FileRef) (bool, error) {
	if err := ref.validate(); err != nil {
		return false, err
	}
	if _, err := s.statClaimPayload(s.blob(ref)); !os.IsNotExist(err) {
		return false, err
	}
	upload, err := s.getUpload(ctx, ref.SHA256)
	if errors.Is(err, tus.ErrNotFound) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	info, err := upload.GetInfo(ctx)
	return err == nil && jobInputUpload(info, ref.SHA256) && info.Size == ref.SizeBytes, err
}

type filePublicationSample struct {
	At    time.Time     `json:"at"`
	Delay time.Duration `json:"delay"`
}

type filePublicationTimings struct {
	MeasuredSince time.Time               `json:"measured_since"`
	LegacyGrace   time.Duration           `json:"legacy_grace"`
	Peaks         []filePublicationSample `json:"peaks"`
}

// Keep a longer observation while it describes the retention window or the
// measured delay itself. Once newer observations cover that period, an old peak
// cannot govern collection forever. With no new evidence, keep the latest.
func (s filePublicationSample) recent(now time.Time, retention time.Duration) bool {
	return now.Sub(s.At) < max(s.Delay, retention)
}

// The timing snapshot is immutable for queue transaction rollback. A newer
// equal or longer sample dominates an older one for both delay and freshness.
func (q *Queue) recordPublicationTiming(now time.Time, delay time.Duration) {
	next := filePublicationTimings{MeasuredSince: now, LegacyGrace: q.s.PublicationHorizon}
	if previous := q.s.PublicationTimings; previous != nil {
		next = *previous
		next.Peaks = nil
		for _, sample := range previous.Peaks {
			if sample.Delay > delay && sample.recent(now, q.fileRetention) {
				next.Peaks = append(next.Peaks, sample)
			}
		}
	}
	next.Peaks = append(next.Peaks, filePublicationSample{At: now, Delay: delay})
	q.s.PublicationTimings = &next
	// An adjacent older release still reads this field on rollback.
	q.s.PublicationHorizon = max(q.s.PublicationHorizon, delay)
}

// Admission pools reserve only each other project's unused entitlement. No
// eviction or retention change; exact worker output transfers remain exempt.
func (q *Queue) projectFileReservationRefusal(ctx context.Context, status FileStoreStatus, payloads map[string]storedPayload, need, growth uint64) error {
	if growth == 0 || ctx.Value(fileStoreAttemptKey{}) != nil || ctx.Value(fileDeclaredOutputKey{}) != nil {
		return nil
	}
	s, identified := ctx.Value(fileStoreSubmissionKey{}).(Spec)
	if identified && q.priorityMatch(s).Tier == "production" {
		return nil
	}
	var withheld uint64
	for project, policy := range q.s.Policies {
		if policy.ReservedFileBytes == 0 || identified && project == s.Project {
			continue
		}
		jobs := q.projectFileJobs(project)
		covered := map[string]uint64{}
		used := uint64(0)
		if l := q.captureProjectFileLedger(project, jobs); l != nil {
			for hash, size := range l.retained {
				if p, ok := payloads[hash]; ok {
					covered[hash] = min(size, p.length)
				}
			}
			used = addDiskBytes(used, l.reserved)
		}
		// Exact missing output identities already consume the global need.
		// Count them against their owner's entitlement even before allocation.
		for _, j := range jobs {
			if terminal(j.State) || cancelled(j) || j.OutputAdmissionPending || j.Spec.OutputDelivery != asyncNAS {
				continue
			}
			for _, ref := range j.PendingOutputRefs {
				covered[ref.SHA256] = max(covered[ref.SHA256], uint64(ref.SizeBytes))
			}
		}
		for _, size := range covered {
			used = addDiskBytes(used, size)
		}
		withheld = addDiskBytes(withheld, policy.ReservedFileBytes-min(policy.ReservedFileBytes, used))
	}
	available := status.FreeBytes - min(status.FreeBytes, withheld)
	if need > available {
		cause := q.capacityCause(status, fileCapacityProject, need, growth, 0, false)
		cause.FileCapacity.AvailableBytes, cause.FileCapacity.ProjectWithheldBytes = available, withheld
		return &HTTPError{Cause: cause, Status: http.StatusInsufficientStorage, Code: "file_store_capacity", Message: fmt.Sprintf("queue-file-store: need=%d bytes available=%d bytes; other projects' reserved_file_bytes=%d protect capacity; release collected results or reduce new input bytes", need, available, withheld)}
	}
	return nil
}
