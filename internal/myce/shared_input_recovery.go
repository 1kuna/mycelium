package myce

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
)

var errSharedRecoveryUnverified = errors.New("shared input recovery unverified")

func (a API) registerSharedInputRecovery(mux *requestMux) {
	mux.HandleFunc("GET /api/workers/shared-input-recovery", func(w http.ResponseWriter, r *http.Request) {
		key := r.URL.Query().Get("key")
		if (FileRef{SHA256: key}).validate() != nil {
			respond(w, nil, errors.New("invalid shared input key"))
			return
		}
		sources, err := a.Queue.sharedInputRecovery(r.Context(), key)
		respond(w, sources, err)
	})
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
	if data, err := os.ReadFile(filepath.Join(path, "recovery.json")); err == nil && json.Unmarshal(data, &saved) == nil {
		if saved.Input.key() == key && c.recoverable(ctx, &saved, path) == nil {
			return &saved, nil
		}
	}
	if record.Recovery != nil && record.Recovery.Input.key() == key && c.recoverable(ctx, record.Recovery, path) == nil {
		return record.Recovery, nil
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
		if input.key() == key && c.Client.HasFile(ctx, ref) == nil {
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
		if (input.NAS == "" || source.Root != "") && c.recoverable(ctx, source, path) == nil {
			return source, nil
		}
	}
	return nil, errSharedRecoveryUnverified
}
