package myce

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"maps"
	"net/http"
	"slices"
	"strings"
	"time"
)

const (
	retryPinCapability  = "retry_file_pins"
	retryPinHolderKind  = "retry_pin"
	retryPinClaimPrefix = "retry-pin:"
)

// Sources selects exact stored outputs or staged inputs from same-project
// jobs. An absolute deadline lets a lost request be retried without renewal.
type FileRetryPinRequest struct {
	Project   string               `json:"project"`
	Key       string               `json:"key"`
	ExpiresAt time.Time            `json:"expires_at"`
	Sources   map[string][]FileRef `json:"sources"`
}

type FileRetryPinStatus struct {
	ID        string    `json:"id"`
	Project   string    `json:"project"`
	ExpiresAt time.Time `json:"expires_at"`
	State     string    `json:"state"`
	FileCount int       `json:"file_count"`
}

type fileRetryPinRecord struct {
	FileRetryPinStatus
	Fingerprint string               `json:"fingerprint"`
	Sources     map[string][]FileRef `json:"sources,omitempty"`
	Remaining   FileManifest         `json:"remaining,omitempty"`
}

func retryPinInvalid(message string) *HTTPError {
	return &HTTPError{Status: http.StatusBadRequest, Code: "retry_pin_invalid", Message: message}
}

func retryPinUnavailable() *HTTPError {
	return &HTTPError{Status: http.StatusGone, Code: "retry_pin_unavailable", Message: "retry pin is expired, released, transferred, or unavailable in this project"}
}

func retryPinClaim(id string) bool { return strings.HasPrefix(id, retryPinClaimPrefix) }

func retryPinReceiptID(digest string) string { return retryPinClaimPrefix + digest }

// Input-claim rows are already understood by the previous queue binary. The
// receipt is settled and the per-digest rows are unsettled, with no submitter
// project. A rolled-back collector keeps the bytes conservatively and leaves
// the receipt row untouched. Only pin-aware queues retire these rows by TTL.
func retryPinKeeperID(pinID, hash string) string { return retryPinClaimPrefix + pinID + ":" + hash }

func (q *Queue) retryPin(project, id string) *fileRetryPinRecord {
	if id == "" {
		return nil
	}
	digest, _, _ := strings.Cut(id, ".")
	pin := q.s.FileInputClaims[retryPinReceiptID(digest)].RetryPin
	if pin == nil || pin.ID != id || pin.Project != project || !q.clock.Now().Before(pin.ExpiresAt) {
		return nil
	}
	return pin
}

func (q *Queue) validateRetryPinUse(s Spec) error {
	if s.RetryPin == "" {
		return nil
	}
	if pin := q.retryPin(s.Project, s.RetryPin); pin == nil || pin.State != "active" {
		return retryPinUnavailable()
	}
	return nil
}

func normalizeRetryPinRequest(req FileRetryPinRequest) (FileRetryPinRequest, FileManifest, string, error) {
	if !validFileProject(req.Project) || validateSubmissionKey(req.Key) != nil || len(req.Sources) == 0 {
		return req, nil, "", retryPinInvalid("pin requires a project, valid key and exact source job IDs with file refs")
	}
	req.ExpiresAt = req.ExpiresAt.UTC()
	req.Sources = maps.Clone(req.Sources)
	files := FileManifest{}
	for id, refs := range req.Sources {
		if id == "" || len(refs) == 0 {
			return req, nil, "", retryPinInvalid("every source requires an exact job ID and at least one file ref")
		}
		req.Sources[id] = slices.Clone(refs)
		slices.SortFunc(req.Sources[id], func(a, b FileRef) int { return strings.Compare(a.SHA256, b.SHA256) })
		for _, ref := range refs {
			if prev, exists := files[ref.SHA256]; ref.validate() != nil || exists && prev != ref {
				return req, nil, "", retryPinInvalid("pin files require consistent SHA-256 and byte counts")
			}
			files[ref.SHA256] = ref
		}
		req.Sources[id] = slices.Compact(req.Sources[id])
	}
	data, err := json.Marshal(req)
	if err != nil {
		return req, nil, "", retryPinInvalid("pin requires a valid absolute expiry")
	}
	hash := sha256.Sum256(data)
	return req, files, hex.EncodeToString(hash[:]), nil
}

func (q *Queue) validateRetryPinSources(req FileRetryPinRequest, now time.Time) error {
	for id, refs := range req.Sources {
		j := q.retainedJob(id)
		if j == nil || j.Spec.Project != req.Project || j.Batch != nil {
			return retryPinInvalid("pin requires exact source job IDs in the same project")
		}
		if deadline := q.fileExpiryDeadline(j); j.FilesExpired || !deadline.IsZero() && !now.Before(deadline) {
			return resultExpired()
		}
		found := make(map[FileRef]bool, len(refs))
		for _, ref := range refs {
			found[ref] = false
		}
		visitJobFileManifests(j, func(kind string, files FileManifest) {
			switch kind {
			case "input", "shared_input", "dependency_input", "result", "fan_out_result":
				for _, ref := range files {
					if _, selected := found[ref]; selected {
						found[ref] = true
					}
				}
			}
		})
		for _, accepted := range found {
			if !accepted {
				return retryPinInvalid("a selected ref is not an accepted output or stored input of its source job")
			}
		}
	}
	return nil
}

// The same publication fence protects verification and commit as in Submit.
// Source identity and logical expiry are rechecked under the writer turn.
func (q *Queue) CreateFileRetryPin(ctx context.Context, req FileRetryPinRequest) (FileRetryPinStatus, error) {
	var out FileRetryPinStatus
	req, files, fingerprint, err := normalizeRetryPinRequest(req)
	if err != nil {
		return out, err
	}
	if err := lockUploadContext(ctx, q.fileLifecycle.RLock, q.fileLifecycle.RUnlock); err != nil {
		return out, err
	}
	defer q.fileLifecycle.RUnlock()
	digest := submissionDigest(req.Project, req.Key)
	receiptID := retryPinReceiptID(digest)
	replay := func(now time.Time) (bool, error) {
		if !now.Before(req.ExpiresAt) {
			return false, retryPinUnavailable()
		}
		if prior := q.s.FileInputClaims[receiptID].RetryPin; prior != nil && now.Before(prior.ExpiresAt) {
			if prior.Fingerprint != fingerprint {
				return false, &HTTPError{Status: http.StatusConflict, Code: "retry_pin_key_conflict", Message: "pin key is already bound to another request in this project"}
			}
			out = prior.FileRetryPinStatus
			return true, nil
		}
		if req.ExpiresAt.Sub(now) > DefaultFileRetention {
			return false, retryPinInvalid("pin expiry must be within the next 72 hours")
		}
		return false, nil
	}

	unlock := requestLock(ctx, &q.mu)
	now := q.clock.Now()
	same, err := replay(now)
	if same || err != nil {
		unlock()
		return out, err
	}
	store, ready := q.files, q.sharedFilesReady()
	if store == nil || !ready {
		unlock()
		return out, fileHoldingsUnavailable()
	}
	err = q.validateRetryPinSources(req, now)
	if q.submitVerificationSlot == nil {
		q.submitVerificationSlot = make(chan struct{}, 1)
	}
	slot := q.submitVerificationSlot
	unlock()
	if err != nil {
		return out, err
	}
	verificationErr := verifySubmissionInputs(ctx, store, files, slot)

	ctx = context.WithValue(ctx, writerTurnClassKey{}, writerSubmission)
	timing := &queueUpdateTiming{}
	err = q.updateRequest(ctx, func() error {
		now := q.clock.Now()
		if same, err := replay(now); same || err != nil {
			return err
		}
		if verificationErr != nil {
			return verificationErr
		}
		if q.files != store || !q.sharedFilesReady() {
			return fileHoldingsUnavailable()
		}
		if err := q.validateRetryPinSources(req, now); err != nil {
			return err
		}
		if err := q.withoutQueueMutex(queueWriteJournaled, timing, true, func() error {
			return q.projectFileQuotaRefusal(req.Project, files, 0)
		}); err != nil {
			return err
		}
		if prior := q.s.FileInputClaims[receiptID].RetryPin; prior != nil {
			q.removeRetryPin(receiptID, prior)
		}
		out = FileRetryPinStatus{ID: digest + "." + ID(), Project: req.Project, ExpiresAt: req.ExpiresAt, State: "active", FileCount: len(files)}
		pin := &fileRetryPinRecord{FileRetryPinStatus: out, Fingerprint: fingerprint, Sources: req.Sources, Remaining: files}
		q.editInputClaims(receiptID)[receiptID] = FileInputClaim{ID: receiptID, At: now, SettledAt: now, RetryPin: pin}
		for hash, ref := range files {
			id := retryPinKeeperID(pin.ID, hash)
			q.editInputClaims(id)[id] = FileInputClaim{ID: id, At: now, File: ref}
		}
		return nil
	}, timing)
	return out, err
}

func (q *Queue) removeRetryPin(receiptID string, pin *fileRetryPinRecord) {
	for hash := range pin.Remaining {
		id := retryPinKeeperID(pin.ID, hash)
		delete(q.editInputClaims(id), id)
	}
	delete(q.editInputClaims(receiptID), receiptID)
}

func (q *Queue) expireRetryPins() {
	now := q.clock.Now()
	for id, row := range q.s.FileInputClaims {
		if pin := row.RetryPin; pin != nil && !now.Before(pin.ExpiresAt) {
			q.removeRetryPin(id, pin)
		}
	}
}

func (q *Queue) changeRetryPin(pin *fileRetryPinRecord, consumed FileManifest, end string) FileRetryPinStatus {
	next := *pin
	next.Remaining = maps.Clone(pin.Remaining)
	for hash := range consumed {
		id := retryPinKeeperID(pin.ID, hash)
		delete(q.editInputClaims(id), id)
		delete(next.Remaining, hash)
	}
	next.FileCount = len(next.Remaining)
	if next.FileCount == 0 {
		next.State, next.Sources = end, nil
	}
	digest, _, _ := strings.Cut(pin.ID, ".")
	id := retryPinReceiptID(digest)
	row := q.s.FileInputClaims[id]
	row.RetryPin = &next
	q.editInputClaims(id)[id] = row
	return next.FileRetryPinStatus
}

func (q *Queue) FileRetryPin(ctx context.Context, project, id string) (FileRetryPinStatus, error) {
	unlock := requestReadLock(ctx, &q.mu)
	defer unlock()
	if pin := q.retryPin(project, id); pin != nil {
		return pin.FileRetryPinStatus, nil
	}
	return FileRetryPinStatus{}, retryPinUnavailable()
}

func (q *Queue) ReleaseFileRetryPin(ctx context.Context, project, id string) (FileRetryPinStatus, error) {
	var out FileRetryPinStatus
	err := q.updateRequest(ctx, func() error {
		pin := q.retryPin(project, id)
		if pin == nil {
			return retryPinUnavailable()
		}
		out = pin.FileRetryPinStatus
		if pin.State == "active" {
			out = q.changeRetryPin(pin, pin.Remaining, "released")
		}
		return nil
	}, nil)
	return out, err
}

func (q *Queue) visitActiveRetryPins(now time.Time, visit func(*fileRetryPinRecord)) {
	for _, row := range q.s.FileInputClaims {
		if pin := row.RetryPin; pin != nil && now.Before(pin.ExpiresAt) && pin.State == "active" {
			visit(pin)
		}
	}
}

func (q *Queue) visitRetryPinKeepers(visit func(FileRef, FileKeepingReference)) {
	q.visitActiveRetryPins(q.clock.Now(), func(pin *fileRetryPinRecord) {
		holder := FileKeepingReference{Kind: retryPinHolderKind, Name: pin.ID, Project: pin.Project}
		for _, ref := range pin.Remaining {
			visit(ref, holder)
		}
	})
}

func (q *Queue) heldRetryPinSources(now time.Time) map[string]bool {
	var held map[string]bool
	q.visitActiveRetryPins(now, func(pin *fileRetryPinRecord) {
		if held == nil {
			held = map[string]bool{}
		}
		for id := range pin.Sources {
			held[id] = true
		}
	})
	return held
}

// Expired producer metadata is usable only through this project's exact pin
// and only when the pin covers every mapped accepted output on the edge.
func (q *Queue) bindRetryPieceDependency(p *Job, a *PieceDependency, s Spec) *PieceBinding {
	if p == nil || !p.FilesExpired {
		return bindPieceDependency(p, a)
	}
	pin := q.retryPin(s.Project, s.RetryPin)
	if pin == nil || len(pin.Sources[p.ID]) == 0 {
		return nil
	}
	accepted := *p
	accepted.FilesExpired = false
	b := bindPieceDependency(&accepted, a)
	if b == nil || len(b.Inputs) != 0 {
		return nil
	}
	for _, ref := range b.Files {
		if held, ok := pin.Remaining[ref.SHA256]; !ok || held != ref || !slices.Contains(pin.Sources[p.ID], ref) {
			return nil
		}
	}
	return b
}

// Run after binding but before committing the accepted submission. Transfer
// only the digests this submission actually keeps. Other stages can consume
// the remainder using the same pin ID.
func (q *Queue) transferRetryPin(j *Job) error {
	pin := q.retryPin(j.Spec.Project, j.Spec.RetryPin)
	if pin == nil || pin.State != "active" {
		return retryPinUnavailable()
	}
	used := FileManifest{}
	note := func(files FileManifest) {
		for _, ref := range files {
			if held, ok := pin.Remaining[ref.SHA256]; ok && held == ref {
				used[ref.SHA256] = ref
			}
		}
	}
	note(submissionFiles(j.Spec))
	if j.Dependency != nil {
		note(j.Dependency.Files)
	}
	if j.FanOut != nil && j.FanOut.Warm != nil {
		for _, binding := range j.FanOut.Warm.Dependencies {
			note(binding.Files)
		}
	}
	if len(used) == 0 || terminal(j.State) {
		return retryPinInvalid("retry submission must bind at least one file held by the pin")
	}
	q.changeRetryPin(pin, used, "transferred")
	return nil
}

func (a API) registerFileRetryPins(mux *requestMux) {
	mux.HandleScopedFunc("POST /api/files/pins", queueFileCustody, func(w http.ResponseWriter, r *http.Request) {
		var request FileRetryPinRequest
		if !decode(w, r, &request) {
			return
		}
		if err := authorizeScopedProject(r.Context(), request.Project); err != nil {
			respond(w, nil, err)
			return
		}
		out, err := a.Queue.CreateFileRetryPin(r.Context(), request)
		respondOperation(w, out, err, "retry_pin_invalid")
	})
	mux.HandleScopedFunc("GET /api/files/pins/{pin}", queueRead, func(w http.ResponseWriter, r *http.Request) {
		project := r.URL.Query().Get("project")
		if err := authorizeScopedProject(r.Context(), project); err != nil {
			respond(w, nil, err)
			return
		}
		out, err := a.Queue.FileRetryPin(r.Context(), project, r.PathValue("pin"))
		respond(w, out, err)
	})
	mux.HandleScopedFunc("DELETE /api/files/pins/{pin}", queueFileCustody, func(w http.ResponseWriter, r *http.Request) {
		project := r.URL.Query().Get("project")
		if err := authorizeScopedProject(r.Context(), project); err != nil {
			respond(w, nil, err)
			return
		}
		out, err := a.Queue.ReleaseFileRetryPin(r.Context(), project, r.PathValue("pin"))
		respondOperation(w, out, err, "retry_pin_invalid")
	})
}
