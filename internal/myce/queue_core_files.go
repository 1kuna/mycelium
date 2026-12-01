//go:build queuecore

package myce

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"slices"
	"time"

	"mycelium/internal/jobfiles"
	core "mycelium/internal/queue"
)

type coreFiles struct {
	store        jobfiles.Store
	custody      jobfiles.Custody
	verification chan struct{}
	shared       bool
}

// Cold jobs and retired receipts still own files. Load the ledger outside
// the writer and use it only while the submission's view fence holds.
func coreSubmissionQuota(ctx context.Context, store *core.Store, q *Queue, spec Spec, files FileManifest) error {
	policy := q.s.Policies[spec.Project]
	if policy.MaxRetainedFileBytes == 0 && policy.MaxAddedFileBytes24h == 0 || q.priorityMatch(spec).Tier == "production" {
		return nil
	}
	ledger := &Queue{s: q.s, clock: q.clock}
	ledger.s.Jobs = maps.Clone(q.s.Jobs)
	ledger.s.Submissions = make(map[string]*submissionRecord)
	ledger.s.FileInputClaims = make(map[string]FileInputClaim)
	if err := store.VisitSplitRecords(ctx, "jobs/", func(id string, data []byte) error {
		if ledger.s.Jobs[id] != nil {
			return nil
		}
		job, err := decodeCoreJob(data)
		if err != nil {
			return err
		}
		if job.ID != id || id == "" {
			return errors.New("invalid queue job identity")
		}
		ledger.s.Jobs[id] = job
		return nil
	}); err != nil {
		return err
	}
	if err := store.VisitSplitRecords(ctx, "submissions/", func(id string, data []byte) error {
		var receipt *submissionRecord
		if err := json.Unmarshal(data, &receipt); err != nil {
			return err
		}
		if receipt == nil {
			return errors.New("invalid queue submission receipt")
		}
		if receipt.Job != nil && ledger.s.Jobs[receipt.Job.ID] == nil {
			ledger.s.Submissions[id] = receipt
		}
		return nil
	}); err != nil {
		return err
	}
	if err := visitCoreInputClaims(ctx, store, func(claim FileInputClaim) {
		if claim.Project == spec.Project {
			ledger.s.FileInputClaims[claim.ID] = claim
		}
	}); err != nil {
		return err
	}
	var declared uint64
	if spec.Disk != nil {
		declared = spec.Disk.OutputBytes
	}
	return ledger.projectFileQuotaRefusal(spec.Project, files, declared)
}

func newCoreFiles(store jobfiles.Store, shared bool) *coreFiles {
	return &coreFiles{store: store, verification: make(chan struct{}, 1), shared: shared}
}

// protectCoreInputs returns custody to the submitter after verification. The
// caller releases it after the queue commit makes the input references durable.
func (f *coreFiles) protectCoreInputs(ctx context.Context, files FileManifest) (func(), error) {
	if len(files) == 0 {
		return func() {}, nil
	}
	if err := files.Validate(); err != nil {
		return nil, err
	}
	if f == nil || f.store.Dir == "" {
		return nil, &HTTPError{Status: 503, Code: "input_blob_unavailable", Message: "queue file store unavailable; retry after storage recovery"}
	}
	select {
	case f.verification <- struct{}{}:
	case <-ctx.Done():
		return nil, ctx.Err()
	}

	type verification struct {
		release func()
		err     error
	}
	done := make(chan verification)
	go func() {
		release, err := f.verifyCoreInputs(ctx, files)
		<-f.verification
		select {
		case done <- verification{release, err}:
		case <-ctx.Done():
			if release != nil {
				release()
			}
		}
	}()
	select {
	case verified := <-done:
		return verified.release, verified.err
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (f *coreFiles) verifyCoreInputs(ctx context.Context, files FileManifest) (_ func(), result error) {
	held := make(map[string]bool)
	var releases []func()
	release := func() {
		for i := len(releases) - 1; i >= 0; i-- {
			releases[i]()
		}
	}
	defer func() {
		if result != nil {
			release()
		}
	}()
	verified := make(map[FileRef]bool)
	for name, ref := range files {
		if verified[ref] {
			continue
		}
		if !held[ref.SHA256] {
			unpin, err := f.custody.Protect(ctx, ref.SHA256)
			if err != nil {
				return nil, err
			}
			held[ref.SHA256] = true
			releases = append(releases, unpin)
		}
		blob, err := f.store.Open(ctx, ref)
		if f.shared && errors.Is(err, os.ErrNotExist) {
			if restoreErr := f.store.Restore(ctx, ref.SHA256); restoreErr == nil {
				blob, err = f.store.Open(ctx, ref)
			} else {
				err = restoreErr
			}
		}
		if err == nil {
			err = blob.Close()
		}
		if err != nil {
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			reason := stagingErrorName(err)
			code, status := "input_blob_unavailable", 503
			if errors.Is(err, os.ErrNotExist) {
				code, status = "input_blob_missing", 409
			} else if reason == "identity_mismatch" {
				code, status = "input_blob_corrupt", 409
			}
			return nil, &HTTPError{Status: status, Code: code, Message: fmt.Sprintf("input=%q blob=%s operation=submit_verify error=%s; upload the original input again before submitting", name, ref.SHA256, reason)}
		}
		verified[ref] = true
	}
	root, err := os.OpenRoot(f.store.Dir)
	if err == nil {
		var blobs *os.File
		blobs, err = root.Open("blobs")
		if err == nil {
			err = errors.Join(blobs.Sync(), blobs.Close())
		}
		err = errors.Join(err, root.Close())
	}
	if err != nil {
		return nil, &HTTPError{Status: 503, Code: "input_blob_unavailable", Message: "input verification durability barrier failed: " + stagingErrorName(err)}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return release, nil
}

func editCoreUploadMarks(tx *coreTx, hash string, change func(jobfiles.UploadMarks) jobfiles.UploadMarks) {
	read, _ := tx.Get(coreRootKey)
	root := read.root
	input, hasInput := root.JobInputUploads[hash]
	output, hasOutput := root.AttemptOutputUploads[hash]
	bundle, hasBundle := root.BundleUploads[hash]
	previous := jobfiles.UploadMarks{
		Input:  jobfiles.UploadMark{At: input, Owned: hasInput},
		Output: jobfiles.UploadMark{At: output, Owned: hasOutput},
		Bundle: jobfiles.UploadMark{At: bundle, Owned: hasBundle},
	}
	next := change(previous)
	if previous == next {
		return
	}
	root = tx.Edit(coreRootKey).root
	setUploadMark(&root.JobInputUploads, hash, next.Input)
	setUploadMark(&root.AttemptOutputUploads, hash, next.Output)
	setUploadMark(&root.BundleUploads, hash, next.Bundle)
}

func coreInputClaimKey(id string) core.Key {
	return core.Key{Kind: core.Catalog, ID: inputClaimRowPrefix + id}
}

func prepareCoreInputClaims(ctx context.Context, store *core.Store, project string, digests map[FileRef]bool) ([]string, error) {
	if len(digests) == 0 {
		return nil, nil
	}
	var ids []string
	err := visitCoreInputClaims(ctx, store, func(claim FileInputClaim) {
		if !claim.Released && claim.SettledAt.IsZero() && claim.Project == project && digests[claim.File] {
			ids = append(ids, claim.ID)
		}
	})
	return ids, err
}

func visitCoreInputClaims(ctx context.Context, store *core.Store, visit func(FileInputClaim)) error {
	return store.VisitRecords(ctx, inputClaimRowPrefix, func(id string, data []byte) error {
		var claim FileInputClaim
		if err := json.Unmarshal(data, &claim); err != nil {
			return err
		}
		if claim.ID != id || id == "" {
			return errors.New("invalid input claim identity")
		}
		visit(claim)
		return nil
	})
}

func coreInputClaim(tx *coreTx, id string) (*FileInputClaim, error) {
	key := coreInputClaimKey(id)
	if record, revision := tx.Get(key); revision != 0 {
		if record == nil {
			return nil, nil
		}
		copy := *record.catalog.(*FileInputClaim)
		return &copy, nil
	}
	data, err := tx.ReadLocal(key.ID)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var claim FileInputClaim
	if err := json.Unmarshal(data, &claim); err != nil {
		return nil, err
	}
	if id == "" || claim.ID != id {
		return nil, errors.New("invalid input claim identity")
	}
	return &claim, nil
}

func settleCoreInputClaims(tx *coreTx, project string, digests map[FileRef]bool, ids []string) error {
	for _, id := range ids {
		claim, err := coreInputClaim(tx, id)
		if err != nil {
			return err
		}
		if claim == nil || claim.Released || !claim.SettledAt.IsZero() || claim.Project != project || !digests[claim.File] {
			continue // The prepared candidate no longer belongs to this submit.
		}
		claim.SettledAt = tx.Now()
		tx.Set(coreInputClaimKey(id), &coreRecord{catalog: claim})
	}
	for ref := range digests {
		editCoreUploadMarks(tx, ref.SHA256, func(marks jobfiles.UploadMarks) jobfiles.UploadMarks {
			if !marks.Input.At.IsZero() {
				marks.Input = jobfiles.UploadMark{}
			}
			return marks
		})
	}
	return nil
}

func coreFileDeadline(root *coreRoot, job *Job, age, checkpointGrace time.Duration, now time.Time) time.Time {
	if p, _ := parseProjectFileRetention(root.Policies[job.Spec.Project].FileRetention); p > 0 && (age == 0 || p < age) {
		age = p
	}
	if job.Spec.localFirst() {
		age = max(age, checkpointGrace)
	}
	return (jobfiles.Retention{
		Age: age, FinishedAt: job.FinishedAt, Finished: terminal(job.State), HasFiles: hasJobFiles(job),
		Expired: job.FilesExpired, PendingCopy: deliveryPending(job) || checkpointMirrorsPending(job),
		PendingExit: job.Spec.localFirst() && attemptReleasePending(job),
	}).Deadline(now)
}

// Expiry is logical before collection. Enrollment records the digest list
// atomically on the job so an outage or restart can finish reclamation.
func expireCoreFiles(tx *coreTx, id string, age, checkpointGrace time.Duration) error {
	j, err := coreJobInTx(tx, id)
	if err != nil || j == nil {
		return err
	}
	root, _ := tx.Get(coreRootKey)
	deadline := coreFileDeadline(root.root, j, age, checkpointGrace, tx.Now())
	if deadline.IsZero() || deadline.After(tx.Now()) {
		return nil
	}
	j, err = editCoreJob(tx, id)
	if err != nil {
		return err
	}
	if j.FinishedAt == nil {
		now := tx.Now()
		j.FinishedAt = &now
		return nil
	}
	j.FilesExpired = true
	enrollFileReclamation(j)
	slices.Sort(j.FileReclamation.Pending)
	return nil
}

// An interrupted upload's data and .info have reusable names. Holding the
// local digest fence cannot stop a previous coordinator unlinking those names.
func (f *coreFiles) interruptedUploadCustody(hash string) func() {
	if f == nil || f.shared {
		return nil
	}
	return f.custody.TryRetire(hash)
}
