package myce

import (
	"context"
	"encoding/json"
	"errors"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strconv"

	"mycelium/internal/jobfiles"
)

// These adapters project queue records into jobfiles without changing their
// SQLite or worker-wire representation.

func jobFileGenerationStateLocked(q *Queue, j *Job, p checkpointPublication) (jobfiles.GenerationState, error) {
	_, live := q.fileGenerationCopy(j, p)
	view := jobfiles.GenerationView{FenceLive: live}
	if live {
		view.Migration = j.CheckpointMigration
		view.MigrationApplied = j.LegacyCheckpointLayout != ""
		view.Floor = checkpointResumeFloor(j)
		if accepted := bestFileCheckpoint(j); accepted != nil {
			value := jobFileGeneration(*accepted)
			view.Accepted = &value
		}
		key := checkpointMirrorKey(p.Attempt, p.Checkpoint.Generation)
		if mirror := j.CheckpointMirrors[key]; mirror != nil && mirror.Delivery.State != "verified" {
			value := jobFileGeneration(mirror.Checkpoint)
			view.Pending = &value
		}
	}
	state, err := view.State(jobFileGeneration(p.Checkpoint), p.Migration)
	switch {
	case errors.Is(err, jobfiles.ErrGenerationStale):
		return "", ErrStale
	case errors.Is(err, jobfiles.ErrGenerationConflict):
		return "", checkpointRefusal("checkpoint_generation_conflict", err.Error())
	case errors.Is(err, jobfiles.ErrGenerationInvalid):
		return "", checkpointRefusal("checkpoint_generation_invalid", err.Error())
	}
	return state, err
}

func (q *Queue) publishJobFileGeneration(ctx context.Context, store *FileStore, p checkpointPublication) error {
	if store == nil {
		return sharedFileStoreUnready()
	}
	q.mu.RLock()
	state, err := jobFileGenerationStateLocked(q, q.s.Jobs[p.ID], p)
	q.mu.RUnlock()
	if err != nil || state != jobfiles.GenerationUpload {
		return err
	}
	var seconds float64
	if len(p.Checkpoint.Files) != 0 {
		var err error
		seconds, err = jobfiles.VerifyGeneration(ctx, jobFileGeneration(p.Checkpoint), func(_ context.Context, _ string, ref jobfiles.Ref) (*os.File, error) {
			return store.Open(ref)
		})
		if err != nil {
			return err
		}
		// A retry after a failed directory sync repeats the barrier rather
		// than trusting a visible blob name.
		if err := store.syncDir(filepath.Join(store.root, "blobs")); err != nil {
			return err
		}
	}
	return q.updateRequest(ctx, func() error {
		if q.files != store {
			return ErrStale
		}
		j := q.touchJob(p.ID)
		state, err := jobFileGenerationStateLocked(q, j, p)
		if err != nil || state != jobfiles.GenerationUpload {
			return err
		}
		if runner := currentAttemptCopy(j); runner != nil && saveDuration(seconds) > 0 {
			runner.CheckpointSaveSeconds = seconds
		}
		if !q.fileCheckpoints && p.Checkpoint.Generation > 0 {
			return q.acceptCheckpointMirror(j, p)
		}
		q.recordFileGeneration(j, p)
		return nil
	})

}

func jobFileGeneration(save FileCheckpoint) jobfiles.Generation {
	return jobfiles.Generation{Number: save.Generation, Files: save.Files}
}

func publishJobFileMirror(ctx context.Context, j Job, dest string, open func(context.Context, jobfiles.Ref) (*os.File, error), progress func(), ledger *transferLedger) error {
	if j.mirror != nil && deliveryDigest(j) != j.mirror.ManifestSHA256 {
		return ErrStale
	}
	root, err := os.OpenRoot(dest)
	if err != nil {
		return err
	}
	defer root.Close()
	if j.mirror != nil {
		if err := checkDeliveryDestination(root, dest, j.mirror.DestinationID); err != nil {
			return err
		}
	}
	groups := map[string]FileManifest{}
	resume := j.mirror != nil && j.mirror.Kind == localFilesProtocol
	policy := mirrorPolicy
	kind, target := "result", deliveryRootID(dest)
	if j.mirror != nil {
		target = j.mirror.DestinationID
	}
	if resume {
		kind = "checkpoint"
		policy = localFilesProtocol
		groups[j.Spec.Outputs[generationMarker]] = j.OutputRefs
	} else {
		for name, ref := range j.OutputRefs {
			decl, ok := outputDeclarationFor(j.Spec.Outputs, name)
			if !ok {
				return ErrStale
			}
			prefix := j.Spec.Outputs[decl]
			if groups[prefix] == nil {
				groups[prefix] = FileManifest{}
			}
			groups[prefix][name] = ref
		}
	}
	for _, prefix := range slices.Sorted(maps.Keys(groups)) {
		files := groups[prefix]
		var receipt []byte
		receiptName := ""
		if j.mirror != nil {
			receiptName = deliveryReceiptName
			receipt, err = json.Marshal(deliveryReceipt{
				DestinationID: j.mirror.DestinationID, Execution: j.mirror.Execution,
				Machine: j.Machine, Session: j.Session, Policy: policy,
				ManifestSHA256: j.mirror.ManifestSHA256, Files: files,
			})
			if err != nil {
				return err
			}
		}
		base := filepath.Join(prefix, j.ID)
		attempt := strconv.Itoa(j.Attempt)
		mirror := jobfiles.Mirror{
			Path: filepath.Join(base, attempt), Stage: filepath.Join(base, ".delivery-"+attempt),
			ReceiptName: receiptName, Receipt: receipt, Files: files, Resume: resume,
			Open: open, SyncDir: syncDeliveryDirectory, Progress: progress, ObserveWrite: ledger.nasMirror(kind, target),
		}
		if err := mirror.Publish(ctx, root); err != nil {
			var failed *jobfiles.ResultTransferError
			if j.mirror == nil && errors.As(err, &failed) {
				name, _ := outputDeclarationFor(j.Spec.Outputs, failed.Name)
				return finalizationErrorFor("output_publication", name, err)
			}
			return err
		}
	}
	return nil
}

func publishOutputDelivery(ctx context.Context, j Job, previous *FileStore, root string, progress func(), ledger *transferLedger) error {
	if previous == nil {
		return ErrStale
	}
	return publishJobFileMirror(ctx, j, root, func(_ context.Context, ref jobfiles.Ref) (*os.File, error) { return previous.Open(ref) }, progress, ledger)
}
