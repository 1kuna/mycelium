package myce

import (
	"context"
	"encoding/json"
	"errors"
	"io/fs"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"mycelium/internal/jobfiles"
)

func generationDirectory(generation int64) string {
	return jobfiles.GenerationDir(generation)
}

func readFileGeneration(root string) (FileCheckpoint, error) {
	return fileGeneration(readTimedFileGeneration(root))
}

// sendingFileGeneration picks the newest generation for publication; every
// path that sends a generation reads it this way (jobfiles.SendingMarker).
func sendingFileGeneration(root string) (FileCheckpoint, error) {
	return fileGeneration(sendingTimedFileGeneration(root))
}

func fileGeneration(marker jobfiles.Marker, err error) (FileCheckpoint, error) {
	return FileCheckpoint{Generation: marker.Checkpoint.Number, Files: marker.Checkpoint.Files}, err
}

func readTimedFileGeneration(root string) (jobfiles.Marker, error) {
	return timedFileGeneration(jobfiles.ReadMarker(root))
}

func sendingTimedFileGeneration(root string) (jobfiles.Marker, error) {
	return timedFileGeneration(jobfiles.SendingMarker(root))
}

func timedFileGeneration(marker jobfiles.Marker, err error) (jobfiles.Marker, error) {
	if errors.Is(err, os.ErrNotExist) {
		marker.Checkpoint.Number = -1
		return marker, nil
	}
	if errors.Is(err, jobfiles.ErrGenerationInvalid) {
		err = checkpointRefusal("checkpoint_generation_invalid", err.Error())
	}
	return marker, err
}

func stoppedPublicationExpired(j *Job, now time.Time) bool {
	if j.State != "stopping" || !j.Spec.localFiles() || !j.ReleaseConfirmed {
		return false
	}
	// A save may consume the whole stop window before the upload can begin.
	// Allow the existing stop grace after exact release, including time for a
	// NAS delivery retry. Repeated receipts retain the first release time.
	c := currentAttemptCopy(j)
	return c != nil && c.ReleasedAt != nil && !now.Before(c.ReleasedAt.Add(StopGrace))
}

func (q *Queue) expireStoppedPublication(j *Job, now time.Time) bool {
	if !stoppedPublicationExpired(j, now) {
		return false
	}
	j = q.touchJob(j.ID)
	for key, m := range j.CheckpointMirrors {
		d := m.Delivery
		if d.Attempt == j.Attempt && d.Machine == j.Machine && d.Session == j.Session && d.State != "verified" {
			delete(j.CheckpointMirrors, key)
		}
	}
	if wallTimeStopped(j) && !cancelled(j) {
		q.finishWallTime(j)
	} else {
		q.requeue(j, "final checkpoint publication expired", false)
	}
	return true
}

// Called with q.mu held. The published bytes and the delivery slot never
// authorize a replaced execution to advance the resume floor.
func (q *Queue) fileGenerationCopy(j *Job, p checkpointPublication, now time.Time) ([]string, bool) {
	if j == nil || cancelled(j) ||
		j.Attempt != p.Attempt || j.Machine != p.Machine || j.Session != p.Session ||
		(j.State != "running" && j.State != "stopping") || stoppedPublicationExpired(j, now) {
		return nil, false
	}
	if !j.Spec.localFiles() && (!p.Migration || !j.CheckpointMigration || !p.Direct && (j.StartedAt != nil || j.State != "running")) {
		return nil, false
	}
	if m := q.s.Machines[p.Machine]; m == nil || m.Session != p.Session {
		return nil, false
	}
	for _, copy := range j.Copies {
		if copy.Attempt == p.Attempt && copy.Machine == p.Machine && copy.Session == p.Session {
			return copy.AllocatedDevices, true
		}
	}
	return nil, false
}

func (q *Queue) recordFileGeneration(j *Job, p checkpointPublication, now time.Time) {
	devices, ok := q.fileGenerationCopy(j, p, now)
	if !ok {
		return
	}
	migrating := p.Migration && j.CheckpointMigration
	if best := bestFileCheckpoint(j); best != nil && (best.Generation > p.Checkpoint.Generation || best.Generation == p.Checkpoint.Generation && !migrating) {
		return
	}
	if migrating {
		if !preservesLegacyCheckpoint(j, bestFileCheckpoint(j), p.Checkpoint) {
			return
		}
		j.LegacyCheckpointLayout = checkpointAppLayout(*j)
		j.Spec.CheckpointPolicy, j.FileTransport, j.CheckpointMigration = "local_files", true, false
		j.CheckpointInterruptionSeconds = q.s.HostInterruptions[hostID(q.s.Machines[p.Machine])].checkpointInterruptionInterval()
		if p.Checkpoint.Generation == 0 {
			return
		}
		j.ResumeFiles = &p.Checkpoint
	}
	if j.FileCheckpoints == nil {
		j.FileCheckpoints = make(map[int]FileCheckpoint)
	}
	j.FileCheckpoints[p.Attempt] = p.Checkpoint
	j.Progress = max(j.Progress, p.Checkpoint.Generation)
	if !migrating || j.CheckpointTarget == nil {
		noteCheckpointTarget(j, allocationMachine(q.s.Machines[p.Machine], devices), p.Attempt, p.Checkpoint.Generation)
	} else {
		j.CheckpointTarget.Generation = p.Checkpoint.Generation
	}
}

func (a API) checkpointGenerationStatus(w http.ResponseWriter, r *http.Request) {
	var p checkpointPublication
	if !decode(w, r, &p) {
		return
	}
	q := a.Queue
	q.mu.RLock()
	state, err := jobFileGenerationStateLocked(q, q.s.Jobs[p.ID], p, q.clock.Now())
	q.mu.RUnlock()
	respondOperation(w, state, err, "checkpoint_invalid")
}

var errCheckpointMirrorPending = &HTTPError{Status: http.StatusServiceUnavailable, Code: "checkpoint_mirror_pending", Message: "file generation is waiting for durable NAS delivery"}

func (w Worker) publishFileGeneration(ctx context.Context, j Job) (int64, error) {
	return w.publishFileGenerationWithStopReceipt(ctx, j, "")
}

func (w Worker) publishFileGenerationWithStopReceipt(ctx context.Context, j Job, receipt string) (int64, error) {
	path := attemptCheckpoint(j)
	save, err := sendingFileGeneration(path)
	if err != nil || save.Generation <= 0 {
		return 0, err
	}
	if allowed, err := mayPublishRunningGeneration(path, receipt, save); err != nil || !allowed {
		return 0, err
	}
	if err := w.sendFileGeneration(ctx, j, save, false); err != nil {
		return 0, err
	}
	// Retire older generations only after the new generation is durable.
	entries, err := os.ReadDir(path)
	if err != nil {
		return 0, err
	}
	for _, entry := range entries {
		if name, ok := strings.CutPrefix(entry.Name(), "generation-"); ok && entry.IsDir() {
			older, err := strconv.ParseInt(name, 10, 64)
			if err == nil && older > 0 && older < save.Generation && entry.Name() == generationDirectory(older) {
				if err = RemoveOwnedTree(filepath.Join(path, entry.Name())); err != nil {
					return 0, err
				}
			}
		}
	}
	return save.Generation, nil
}

func (w Worker) sendFileGeneration(ctx context.Context, j Job, save FileCheckpoint, migration bool) error {
	return sendJobFileCheckpoint(ctx, w, j, save, migration)
}

func openGenerationFile(root *os.Root, name string, ref FileRef) (*os.File, error) {
	f, err := jobfiles.OpenRegular(root, name)
	if err != nil {
		return nil, err
	}
	info, err := f.Stat()
	if err != nil || info.Size() != ref.SizeBytes {
		return nil, errors.Join(errors.New("checkpoint file size mismatch"), err, f.Close())
	}
	return f, nil
}

func verifiedFileGenerationMirror(j *Job, save FileCheckpoint) *CheckpointMirror {
	marker := save.Files[generationMarker]
	for _, m := range j.CheckpointMirrors {
		if m.Delivery.State == "verified" && m.Checkpoint.Generation == save.Generation &&
			m.Checkpoint.Files[generationMarker] == marker {
			return m
		}
	}
	return nil
}

// A released folder is rebuildable only if it holds the exact accepted
// generation and helper metadata. Preserve failed, partial or unrelated writes.
func disposableFileGeneration(ctx context.Context, path string, save FileCheckpoint) bool {
	root, err := os.OpenRoot(path)
	if err != nil {
		return false
	}
	defer root.Close()
	files := 0
	dir := generationDirectory(save.Generation)
	err = fs.WalkDir(root.FS(), ".", func(name string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if entry.IsDir() && (name == "." || name == dir || strings.HasPrefix(name, dir+"/")) {
			return nil
		}
		if entry.Type().IsRegular() && (name == checkpointAck || name == checkpointAwait || name == jobfiles.GenerationSending || name == ".myce-writer.lock") {
			return nil
		}
		ref, ok := save.Files[name]
		if !ok {
			return errors.New("unpublished checkpoint file")
		}
		f, err := openGenerationFile(root, name, ref)
		if err != nil {
			return err
		}
		actual, err := IdentifyOpenFile(ctx, f)
		if err = errors.Join(err, f.Close()); err != nil {
			return err
		}
		if actual != ref {
			return errors.New("unpublished checkpoint content")
		}
		files++
		return nil
	})
	return err == nil && files == len(save.Files)
}

func (w Worker) restoreFileGeneration(ctx context.Context, j Job, stage string) error {
	save := *j.ResumeFiles
	if err := save.Files.Validate(); err != nil {
		return err
	}
	ctx = withFileStoreAttempt(ctx, j)
	disk, err := workerDiskProbe(stage)
	if err != nil {
		return err
	}
	release, err := w.diskBudget.reserve(ctx, stage, manifestDiskBytes(save.Files), cacheFreeFloor(disk.TotalBytes))
	if err != nil {
		return err
	}
	defer release()
	return jobfiles.RestoreGeneration(ctx, stage, jobFileGeneration(save), func(ctx context.Context, ref jobfiles.Ref, path string) error {
		return w.Client.retryCheckpointTransfer(ctx, func(c Client) error {
			return c.downloadFile(ctx, ref, path, "/api/files/checkpoint/resume/"+ref.SHA256)
		})
	})
}

func (a API) checkpointGenerationDownload(w http.ResponseWriter, r *http.Request) {
	r, err := fileStoreSubmissionRequest(r)
	if err != nil {
		respond(w, nil, err)
		return
	}
	_, ok := r.Context().Value(fileStoreAttemptKey{}).(fileStoreAttempt)
	if !ok {
		respond(w, nil, ErrStale)
		return
	}

	q := a.Queue
	hash := r.PathValue("hash")
	var rootPath, mirrorPath, destination string
	var ref FileRef
	var authorized bool
	unlock := requestReadLock(r.Context(), &q.mu)
	store := q.files
	j, err := q.fileStoreAttemptJob(r.Context(), false)
	if err == nil && j != nil && j.Spec.localFiles() && j.ResumeFiles != nil {
		m := verifiedFileGenerationMirror(j, *j.ResumeFiles)
		for name, candidate := range j.ResumeFiles.Files {
			if candidate.SHA256 == hash {
				authorized, ref = true, candidate
				if m != nil {
					rootPath, destination = q.root, m.Delivery.DestinationID
					mirrorPath = filepath.Join(m.Prefix, j.ID, strconv.Itoa(m.Delivery.Attempt), name)
				}
				break
			}
		}
	}
	unlock()
	if !authorized {
		respond(w, nil, ErrStale)
		return
	}
	serveAcceptedCheckpoint(w, r, store, rootPath, mirrorPath, destination, ref)
}

// No worker-side force deadline: the detached custodian sets its own, and an
// XPU kernel has no provable safe point. Final transfer has its own retry and
// custody protocol.
const checkpointExitGrace time.Duration = -1

// A first local save has no timing evidence. It still ends (#2653): at 100 MB/s
// a 41 GiB first save takes about 7 minutes, leaving as long again to reach a
// safe point. Then KILL; the last accepted generation stays the resume point.
const unmeasuredSaveExitGrace = 15 * time.Minute
const saveAndExitCapability = "checkpoint_save_and_exit_v1"

func (q *Queue) saveAndExit(j *Job) bool {
	if j.State != "stopping" || !j.Spec.localFiles() || cancelled(j) || wallTimeStopped(j) {
		return false
	}
	m := q.s.Machines[j.Machine]
	if m == nil || m.Session != j.Session || !slices.Contains(m.Capabilities, saveAndExitCapability) {
		return false
	}
	switch attemptMove(j) {
	case moveUnavailable, moveSleep:
		return false
	case "":
		// A previous queue version may have persisted the stop before takeover.
	default:
		return true
	}
	stop := priorityStop(j)
	return m.Leaving && j.Reason == maintenanceStopCause || j.YieldPause != nil ||
		stop != nil && stop.Cause != sharedHostPressureCause ||
		j.Reason == "machine leaving" || j.Reason == "hypha waiting: "+ownerIdleReason
}

const checkpointAwait = ".myce-awaiting.json"

func checkpointStopName(j Job) string {
	return "checkpoint-stop-" + j.ID + "-" + strconv.Itoa(j.Attempt) + ".json"
}

// The stop receipt is written before signaling. Running publication can still
// finish the prior save, so a final save waiting on its ack can make progress.
// The receipt lives outside the payload's writable checkpoint directory.
func (p *process) recordCheckpointStop() (time.Duration, error) {
	if p.checkpointStopDir == "" {
		return 0, nil
	}
	marker, _ := jobfiles.ReadMarker(attemptCheckpoint(p.job))
	name := checkpointStopName(p.job)
	if _, err := os.Stat(filepath.Join(p.checkpointStopDir, name)); os.IsNotExist(err) {
		if err := saveWorkerJSON(p.checkpointStopDir, name, marker.Checkpoint.Number); err != nil {
			return 0, err
		}
	} else if err != nil {
		return 0, err
	}
	return saveDuration(marker.Checkpoint.SaveSeconds), nil
}

func (w Worker) publishRunningFileCheckpoint(ctx context.Context, j Job, spool string) (int64, error) {
	if j.LegacyCheckpointLayout != "" {
		return w.publishCompatibleCheckpoint(ctx, j)
	}
	if !j.Spec.localFiles() {
		return w.publishFileCheckpointContext(ctx, j, spool)
	}
	return w.publishFileGenerationWithStopReceipt(ctx, j, filepath.Join(spool, checkpointStopName(j)))
}

func mayPublishRunningGeneration(root, receipt string, save FileCheckpoint) (bool, error) {
	if receipt == "" {
		return true, nil // Exit and cleanup have already been observed.
	}
	data, err := os.ReadFile(receipt)
	if os.IsNotExist(err) {
		return true, nil // The marker was read before the stop receipt appeared.
	}
	if err != nil {
		return false, err
	}
	var beforeStop int64
	if err = json.Unmarshal(data, &beforeStop); err != nil {
		return false, err
	}
	if save.Generation <= beforeStop {
		return true, nil
	}
	// A periodic save can finish between the stop sample and TERM. The helper
	// can explicitly request its ack when it starts a subsequent save.
	data, err = readLocalGeneration(root, checkpointAwait, 1024)
	if os.IsNotExist(err) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	var request checkpointAcknowledgement
	if err = json.Unmarshal(data, &request); err != nil {
		return false, err
	}
	return request == (checkpointAcknowledgement{localFilesProtocol, save.Generation, save.Files[generationMarker]}), nil
}

func (q *Queue) stoppingAttemptDirective(j *Job) AttemptDirective {
	saveAndExit := q.saveAndExit(j)
	now := q.clock.Now()
	return AttemptDirective{
		Execution: Execution{ID: j.ID, Attempt: j.Attempt},
		Session:   j.Session, Stop: true, UserCancel: cancelled(j), PriorityStop: priorityStop(j),
		MoveReason: attemptMove(j), SaveAndExit: saveAndExit, Kill: !saveAndExit && expired(j.StopAt, now),
		GraceSeconds: max(0, j.StopAt.Sub(now).Seconds()),
	}
}
