package myce

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"
)

var errSharedRecoveryUnverified = errors.New("shared input recovery unverified")

const (
	sharedInputBlobRecoveryPath  = "/api/workers/shared-input-blob-recovery"
	sharedInputBlobCustodyHeader = "X-Myce-Blob-Custody"
)

func (a API) registerSharedInputRecovery(mux *requestMux) {
	mux.HandleFunc("GET /api/workers/shared-input-recovery", func(w http.ResponseWriter, r *http.Request) {
		key := r.URL.Query().Get("key")
		if (FileRef{SHA256: key}).Validate() != nil {
			respond(w, nil, errors.New("invalid shared input key"))
			return
		}
		sources, err := a.Queue.sharedInputRecovery(r.Context(), key)
		respond(w, sources, err)
	})
	mux.HandleFunc("HEAD "+sharedInputBlobRecoveryPath, func(w http.ResponseWriter, r *http.Request) {
		query := r.URL.Query()
		size, err := strconv.ParseInt(query.Get("size"), 10, 64)
		ref := FileRef{SHA256: query.Get("hash"), SizeBytes: size}
		if err != nil || ref.Validate() != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		if !a.Queue.sharedInputBlobRecoverable(r.Context(), ref) {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		w.Header().Set(sharedInputBlobCustodyHeader, "retained")
		w.WriteHeader(http.StatusNoContent)
	})
}

// A normal blob HEAD refreshes publication grace and can restore from trash.
// Recovery evidence requires a verified copy that an existing committed
// reference keeps. Publication grace alone cannot protect a worker's last copy.
func (q *Queue) sharedInputBlobRecoverable(ctx context.Context, ref FileRef) bool {
	index := q.publishedReads.Load()
	if index == nil {
		return false
	}
	capture := index.capture
	store := capture.source.files
	if store == nil {
		return false
	}
	path := store.blob(ref)
	before, err := os.Lstat(path)
	if err != nil || !before.Mode().IsRegular() || before.Size() != ref.SizeBytes || !capture.keepsRecoveryBlob(ctx, ref, q.clock.Now()) {
		return false
	}
	if verifyFile(ctx, path, ref) != nil || !q.sharedTurnCurrent(ctx) {
		return false
	}
	// Refresh custody after hashing a large blob. A new queue publication may
	// have removed its keeper or changed the store while the read ran.
	capture = q.publishedReads.Load().capture
	if capture.source.files != store || !capture.keepsRecoveryBlob(ctx, ref, q.clock.Now()) {
		return false
	}
	after, err := os.Lstat(path)
	if err != nil || !os.SameFile(before, after) || before.Size() != after.Size() || !before.ModTime().Equal(after.ModTime()) {
		return false
	}
	unlock := requestReadLock(ctx, &q.mu)
	defer unlock()
	latest := q.publishedReads.Load().capture
	return ctx.Err() == nil && latest.generation == capture.generation && latest.source.files == store &&
		latest.environments == capture.environments
}

func (capture *committedReadCapture) keepsRecoveryBlob(ctx context.Context, ref FileRef, now time.Time) bool {
	state, _, err := capture.generation.inputs(ctx)
	if err != nil {
		return false
	}
	view := Queue{
		s: state, environments: *capture.environments,
		clock: observationClock{now}, fileRetention: capture.source.fileRetention,
	}
	var kept bool
	view.visitFileReferences(func(file FileRef, flags fileReferenceFlags, _ FileKeepingReference) {
		kept = kept || file.SHA256 == ref.SHA256 && flags&fileKept != 0
	})
	return kept
}

func (c Client) verifySharedInputBlob(ctx context.Context, ref FileRef) error {
	if err := ref.Validate(); err != nil {
		return err
	}
	path := sharedInputBlobRecoveryPath + "?hash=" + ref.SHA256 + "&size=" + strconv.FormatInt(ref.SizeBytes, 10)
	c.singleAttempt = true
	response, err := c.fileRequest(ctx, http.MethodHead, path, nil, nil)
	if err != nil {
		return err
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusNoContent {
		return fileTransferError(response, "file transfer failed", c.clock().Now())
	}
	// An older queue's 204 certifies the hash without proving retention.
	if response.Header.Get(sharedInputBlobCustodyHeader) != "retained" {
		return errSharedRecoveryUnverified
	}
	return nil
}

// Retained declarations provide candidate locators, never deletion authority.
// Read the immutable generation outside q.mu and let the worker verify the
// bytes at its own mount before evicting anything.
func (q *Queue) sharedInputRecovery(ctx context.Context, key string) ([]SharedInput, error) {
	index := q.publishedReads.Load()
	if index == nil {
		return nil, errors.New("shared input recovery history unavailable")
	}
	state, _, err := index.capture.generation.inputs(ctx)
	if err != nil {
		return nil, err
	}
	seen := map[[2]string]bool{}
	var inputs []SharedInput
	add := func(j *Job) {
		for _, input := range j.Spec.SharedInputs {
			locator := [2]string{input.NAS, input.ManifestFile}
			if !seen[locator] && input.key() == key && input.validate() == nil {
				inputs = append(inputs, input)
				seen[locator] = true
			}
		}
	}
	for _, j := range state.Jobs {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		add(j)
	}
	for _, record := range state.Submissions {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if record.Job != nil && state.Jobs[record.Job.ID] == nil {
			add(record.Job)
		}
	}
	slices.SortFunc(inputs, func(a, b SharedInput) int {
		if order := strings.Compare(a.NAS, b.NAS); order != 0 {
			return order
		}
		return strings.Compare(a.ManifestFile, b.ManifestFile)
	})
	return inputs, nil
}

// Caller holds the completed entry's use/build fence. A partial transfer
// cannot use this fallback because its ready manifest has never been published.
func (c *SharedInputCache) verifySharedRecovery(ctx context.Context, path, key string, record sharedEntry, mode diskCacheEviction) (*sharedRecoverySource, error) {
	var saved sharedRecoverySource
	data, err := os.ReadFile(filepath.Join(path, "recovery.json"))
	if err != nil || json.Unmarshal(data, &saved) != nil {
		saved = sharedRecoverySource{}
	}
	for _, source := range []*sharedRecoverySource{&saved, record.Recovery} {
		if source != nil && c.verifySharedSource(ctx, key, source, mode) == nil {
			return source, nil
		}
	}
	// Admission's filesystem-pressure path holds the worker's disk ledger.
	// Recover history during explicit prune or off-ledger routine trimming.
	if mode == pressureEviction || c.legacyRecoveryRoot == nil {
		return nil, errSharedRecoveryUnverified
	}
	// The completed single-file manifest can reconstruct the exact blob
	// identity even when the originating job has aged out of queue history.
	if ref, ok := record.Files["."]; ok && len(record.Files) == 1 {
		input := SharedInput{SHA256: ref.SHA256, SizeBytes: ref.SizeBytes}
		if input.key() == key && c.Client.verifySharedInputBlob(ctx, ref) == nil {
			return &sharedRecoverySource{Input: input}, nil
		}
	}
	var inputs []SharedInput
	if err := c.Client.Call(ctx, "GET", "/api/workers/shared-input-recovery?key="+key, nil, &inputs); err != nil {
		return nil, errSharedRecoveryUnverified
	}
	for _, input := range inputs {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if input.key() != key || input.validate() != nil {
			continue
		}
		source := &sharedRecoverySource{Input: input, Root: c.legacyRecoveryRoot()}
		if c.verifySharedSource(ctx, key, source, mode) == nil {
			return source, nil
		}
	}
	return nil, errSharedRecoveryUnverified
}

func (c *SharedInputCache) verifySharedSource(ctx context.Context, key string, source *sharedRecoverySource, mode diskCacheEviction) error {
	input := source.Input
	if input.validate() != nil || input.key() != key {
		return errSharedRecoveryUnverified
	}
	// A sibling entry is also managed cache storage and can disappear in
	// another prune. It cannot serve as evidence of an independent copy.
	err := c.recoverable(ctx, source, c.cache.Root)
	if err != nil && mode != pressureEviction && input.NAS != "" && input.ManifestFile == "" && len(input.Manifest) == 0 {
		// Files and archives have the same identity regardless of source. A
		// retained archive digest can prove the whole extracted tree even if
		// the NAS locator has disappeared and ready.json lists only its members.
		return c.Client.verifySharedInputBlob(ctx, input.ref())
	}
	return err
}
