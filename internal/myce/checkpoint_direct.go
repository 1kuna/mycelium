package myce

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strconv"

	"mycelium/internal/jobfiles"
)

const checkpointDirectEndpoint = "/api/files/checkpoint/direct"

type checkpointDirectRequest struct {
	checkpointPublication
	CheckOnly bool `json:"check_only,omitempty"`
	Commit    bool `json:"commit,omitempty"`
}

type checkpointDirectPlan struct {
	State         jobfiles.GenerationState `json:"state"`
	Prefix        string                   `json:"prefix,omitempty"`
	DestinationID string                   `json:"destination_id,omitempty"`
}

func (a API) checkpointDirect(w http.ResponseWriter, r *http.Request) {
	var request checkpointDirectRequest
	if !decode(w, r, &request) {
		return
	}
	plan, err := a.Queue.directCheckpoint(r.Context(), request)
	respondOperation(w, plan, err, "checkpoint_invalid")
}

func (q *Queue) directCheckpoint(ctx context.Context, request checkpointDirectRequest) (checkpointDirectPlan, error) {
	p := request.checkpointPublication
	p.Direct = true
	if len(p.Checkpoint.Files) == 0 || p.Checkpoint.Files.Validate() != nil {
		return checkpointDirectPlan{}, checkpointRefusal("checkpoint_generation_invalid", "expected a complete local-files generation manifest")
	}
	q.mu.RLock()
	root := q.root
	plan, mirror, err := q.directCheckpointLocked(p, request.CheckOnly && !request.Commit)
	q.mu.RUnlock()
	if err != nil || request.CheckOnly || plan.State != jobfiles.GenerationUpload {
		return plan, err
	}
	nas, err := os.OpenRoot(root)
	if err != nil {
		return plan, directCheckpointUnavailable(err)
	}
	defer nas.Close()
	if !request.Commit {
		// Other hosts may mount the same share under a different path.
		if err := registerDeliveryAlias(nas, plan.DestinationID); err != nil {
			return plan, directCheckpointUnavailable(err)
		}
		return plan, nil
	}
	if err := verifyDirectCheckpointDestination(nas, plan.DestinationID); err != nil {
		return plan, directCheckpointUnavailable(err)
	}
	path := directCheckpointPath(plan.Prefix, p.Execution)
	seconds, err := jobfiles.VerifyGeneration(ctx, jobFileGeneration(p.Checkpoint), func(ctx context.Context, name string, ref jobfiles.Ref) (*os.File, error) {
		f, err := openGenerationFile(nas, filepath.Join(path, name), ref)
		if err != nil {
			return nil, err
		}
		actual, err := IdentifyOpenFile(ctx, f)
		q.transferLedger.record(transferRecord{Kind: "checkpoint", Via: "nas", Dir: "in", Bytes: actual.SizeBytes})
		if actual != ref || err != nil {
			return nil, errors.Join(jobfiles.ErrIntegrity, err, f.Close())
		}
		if name == generationMarker {
			if _, err := f.Seek(0, io.SeekStart); err != nil {
				return nil, errors.Join(err, f.Close())
			}
		}
		return f, nil
	})
	if err != nil {
		return plan, directCheckpointUnavailable(err)
	}
	err = q.updateRequest(ctx, func() error {
		current, _, err := q.directCheckpointLocked(p, false)
		if err != nil || current.State == jobfiles.GenerationAccepted {
			return err
		}
		if current != plan || q.root != root {
			return ErrStale
		}
		j := q.touchJob(p.ID)
		now := q.clock.Now()
		mirror.Delivery.State, mirror.Delivery.VerifiedAt = "verified", &now
		if j.CheckpointMirrors == nil {
			j.CheckpointMirrors = map[string]*CheckpointMirror{}
		}
		j.CheckpointMirrors[checkpointMirrorKey(p.Attempt, p.Checkpoint.Generation)] = mirror
		if runner := currentAttemptCopy(j); runner != nil && saveDuration(seconds) > 0 {
			runner.CheckpointSaveSeconds = seconds
		}
		q.recordFileGeneration(j, p)
		return nil
	})
	if err == nil {
		plan.State = jobfiles.GenerationAccepted
	}
	return plan, err
}

// Called under q.mu. A pre-start query may discover support for deferred
// migration. Only Started authorizes publication or a verified resume point.
func (q *Queue) directCheckpointLocked(p checkpointPublication, checkOnly bool) (checkpointDirectPlan, *CheckpointMirror, error) {
	j := q.s.Jobs[p.ID]
	state, err := jobFileGenerationStateLocked(q, j, p)
	plan := checkpointDirectPlan{State: state}
	if err != nil {
		return plan, nil, err
	}
	if !checkOnly && j.StartedAt == nil {
		return plan, nil, ErrStale
	}
	if state != jobfiles.GenerationUpload {
		return plan, nil, nil
	}
	if q.fileCheckpoints || q.root == "" {
		return plan, nil, checkpointRefusal("checkpoint_direct_unavailable", "direct publication requires a shared checkpoint root")
	}
	if !checkOnly && !q.checkpointsAvailable() {
		return plan, nil, directCheckpointUnavailable(errDeliveryDestination)
	}
	mirror, err := q.newCheckpointMirror(j, p)
	if err == nil {
		plan.Prefix, plan.DestinationID = mirror.Prefix, mirror.Delivery.DestinationID
	}
	return plan, mirror, err
}

func directCheckpointUnavailable(err error) error {
	return &HTTPError{Status: http.StatusServiceUnavailable, Code: "checkpoint_mirror_unavailable", Message: "direct NAS checkpoint is unavailable: " + stagingErrorName(err)}
}

func directCheckpointPath(prefix string, execution Execution) string {
	return filepath.Join(prefix, execution.ID, strconv.Itoa(execution.Attempt))
}

// Require the queue's alias even when both hosts use the same mount path.
// An unmounted local directory must never become the destination by name alone.
func verifyDirectCheckpointDestination(root *os.Root, destination string) error {
	if err := (FileRef{SHA256: destination}).Validate(); err != nil {
		return errDeliveryDestination
	}
	if _, err := root.Lstat(filepath.Join(deliveryAliases, destination)); err != nil {
		return errDeliveryDestination
	}
	return nil
}

func (w Worker) directCheckpointRoot() string {
	if w.CheckpointRoot != "" {
		return w.CheckpointRoot
	}
	if w.rootMonitor == nil || w.Machine.nasFree() {
		return ""
	}
	w.rootMonitor.mu.Lock()
	defer w.rootMonitor.mu.Unlock()
	return w.rootMonitor.paths["checkpoint"]
}

func (c Client) requestDirectCheckpoint(ctx context.Context, request checkpointDirectRequest) (checkpointDirectPlan, error) {
	var plan checkpointDirectPlan
	err := c.retryCheckpointTransfer(ctx, retryTransient, func(one Client) error {
		plan = checkpointDirectPlan{}
		return one.Call(ctx, http.MethodPost, checkpointDirectEndpoint, request, &plan)
	})
	return plan, err
}

func (w Worker) sendDirectCheckpoint(ctx context.Context, j Job, p checkpointPublication) error {
	request := checkpointDirectRequest{checkpointPublication: p}
	plan, err := w.Client.requestDirectCheckpoint(ctx, request)
	if err != nil {
		return err
	}
	if plan.State == jobfiles.GenerationPending {
		return errCheckpointMirrorPending
	}
	if plan.State == jobfiles.GenerationUpload {
		if err := w.copyDirectCheckpoint(ctx, j, p, plan); err != nil {
			return err
		}
		request.Commit = true
		plan, err = w.Client.requestDirectCheckpoint(ctx, request)
		if err != nil {
			return err
		}
	}
	if plan.State != jobfiles.GenerationAccepted {
		return errCheckpointMirrorPending
	}
	return writeCheckpointAck(attemptCheckpoint(j), localFilesProtocol, p.Checkpoint)
}

func (w Worker) copyDirectCheckpoint(ctx context.Context, j Job, p checkpointPublication, plan checkpointDirectPlan) error {
	path := w.directCheckpointRoot()
	if path == "" {
		return errDeliveryDestination
	}
	for _, unavailable := range w.sampleStorageRoots(ctx, path) {
		if unavailable.Root == "checkpoint" {
			return errDeliveryDestination
		}
	}
	nas, err := os.OpenRoot(path)
	if err != nil {
		return err
	}
	defer nas.Close()
	if err := verifyDirectCheckpointDestination(nas, plan.DestinationID); err != nil {
		return err
	}
	local, err := os.OpenRoot(attemptCheckpoint(j))
	if err != nil {
		return err
	}
	defer local.Close()
	names := make(map[FileRef]string, len(p.Checkpoint.Files))
	for name, ref := range p.Checkpoint.Files {
		names[ref] = name
	}
	// The receipt identifies the manifest and execution across coordinator
	// handovers, independently of each coordinator's mount path.
	receipt, err := json.Marshal(p)
	if err != nil {
		return err
	}
	final := directCheckpointPath(plan.Prefix, p.Execution)
	mirror := jobfiles.Mirror{
		Path: final, Stage: filepath.Join(filepath.Dir(final), ".delivery-"+filepath.Base(final)),
		ReceiptName: deliveryReceiptName, Receipt: receipt, Files: p.Checkpoint.Files, Resume: true,
		Open: func(_ context.Context, ref jobfiles.Ref) (*os.File, error) {
			return openGenerationFile(local, jobfiles.SentName(names[ref]), ref)
		},
		SyncDir: syncDeliveryDirectory, ObserveWrite: w.Client.transferLedger.nasMirror("checkpoint", plan.DestinationID),
	}
	return mirror.Publish(ctx, nas)
}
