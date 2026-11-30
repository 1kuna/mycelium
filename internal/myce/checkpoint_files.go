package myce

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io/fs"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"time"
)

const generationManifestLimit = 1 << 20

const (
	generationUpload   = "upload"
	generationPending  = "pending"
	generationAccepted = "accepted"
)

func generationDirectory(generation int64) string {
	return "generation-" + strconv.FormatInt(generation, 10)
}

type timedFileGeneration struct {
	Protocol   string `json:"protocol"`
	Checkpoint struct {
		FileCheckpoint
		SaveSeconds      float64 `json:"save_seconds"`
		LegacyGeneration *int64  `json:"legacy_generation,omitempty"`
		LegacyLayout     string  `json:"legacy_layout,omitempty"`
	} `json:"myce_checkpoint"`
}

func decodeFileGeneration(data []byte) (FileCheckpoint, error) {
	marker, err := decodeTimedFileGeneration(data)
	return marker.Checkpoint.FileCheckpoint, err
}

func decodeTimedFileGeneration(data []byte) (timedFileGeneration, error) {
	var marker timedFileGeneration
	save := &marker.Checkpoint
	if len(data) > generationManifestLimit || json.Unmarshal(data, &marker) != nil ||
		marker.Protocol != localFilesProtocol || save.Generation <= 0 || len(save.Files) == 0 || save.Files.validate() != nil {
		return timedFileGeneration{}, checkpointRefusal("checkpoint_generation_invalid", "expected a complete local-files generation manifest")
	}
	if save.LegacyLayout != "" && (save.LegacyGeneration == nil || save.LegacyLayout != implicitCheckpointLayout && save.LegacyLayout != "local_first") {
		return timedFileGeneration{}, checkpointRefusal("checkpoint_generation_invalid", "invalid migrated checkpoint layout")
	}
	prefix := generationDirectory(save.Generation) + "/"
	for name := range save.Files {
		if !strings.HasPrefix(name, prefix) {
			return timedFileGeneration{}, checkpointRefusal("checkpoint_generation_invalid", "checkpoint files must belong to their generation directory")
		}
	}
	sum := sha256.Sum256(data)
	save.Files[generationMarker] = FileRef{SHA256: hex.EncodeToString(sum[:]), SizeBytes: int64(len(data))}
	return marker, nil
}

func readFileGeneration(root string) (FileCheckpoint, error) {
	marker, err := readTimedFileGeneration(root)
	return marker.Checkpoint.FileCheckpoint, err
}

func readTimedFileGeneration(root string) (timedFileGeneration, error) {
	data, err := readLocalGeneration(root, generationMarker, generationManifestLimit)
	if os.IsNotExist(err) {
		var marker timedFileGeneration
		marker.Checkpoint.Generation = -1
		return marker, nil
	}
	if err != nil {
		return timedFileGeneration{}, err
	}
	return decodeTimedFileGeneration(data)
}

func verifyFileGenerationStore(store *FileStore, expected FileCheckpoint) (float64, error) {
	ref, ok := expected.Files[generationMarker]
	if !ok || ref.SizeBytes > generationManifestLimit {
		return 0, checkpointRefusal("checkpoint_generation_invalid", "generation manifest missing or too large")
	}
	store.restoreMissing(ref.SHA256)
	data, err := readLocalGeneration(filepath.Join(store.root, "blobs"), ref.SHA256, generationManifestLimit)
	if err != nil {
		return 0, err
	}
	save, err := decodeTimedFileGeneration(data)
	if err != nil {
		return 0, err
	}
	if !reflect.DeepEqual(save.Checkpoint.FileCheckpoint, expected) {
		return 0, checkpointRefusal("checkpoint_generation_invalid", "generation does not match immutable manifest")
	}
	return save.Checkpoint.SaveSeconds, nil
}

func (q *Queue) fileGenerationState(p checkpointPublication) (string, error) {
	q.mu.RLock()
	defer q.mu.RUnlock()
	return q.fileGenerationStateLocked(q.s.Jobs[p.ID], p)
}

func (q *Queue) fileGenerationStateLocked(j *Job, p checkpointPublication) (string, error) {
	if _, ok := q.fileGenerationCopy(j, p); !ok {
		return "", ErrStale
	}
	migrating := p.Migration && j.CheckpointMigration
	best := bestFileCheckpoint(j)
	if p.Migration && !migrating && j.LegacyCheckpointLayout == "" {
		return "", ErrStale
	}
	if p.Migration && p.Checkpoint.Generation == 0 && len(p.Checkpoint.Files) == 0 {
		if best != nil || checkpointResumeFloor(j) > 0 {
			return "", ErrStale
		}
		if migrating {
			return generationUpload, nil
		}
		return generationAccepted, nil
	}
	if migrating && !preservesLegacyCheckpoint(j, best, p.Checkpoint) {
		return "", ErrStale
	}
	if p.Checkpoint.Generation <= 0 || p.Checkpoint.Files[generationMarker].SizeBytes == 0 {
		return "", checkpointRefusal("checkpoint_generation_invalid", "expected a positive generation and its manifest")
	}
	if best != nil {
		if p.Checkpoint.Generation < best.Generation {
			return "", ErrStale
		}
		if p.Checkpoint.Generation == best.Generation && !migrating {
			if !reflect.DeepEqual(*best, p.Checkpoint) {
				return "", checkpointRefusal("checkpoint_generation_conflict", "accepted generation cannot change bytes")
			}
			return generationAccepted, nil
		}
	}
	if p.Migration && !migrating {
		return "", ErrStale
	}
	for _, m := range j.CheckpointMirrors {
		if m.Delivery.Attempt != p.Attempt || m.Delivery.State == "verified" {
			continue
		}
		if !reflect.DeepEqual(m.Checkpoint, p.Checkpoint) {
			return "", checkpointRefusal("checkpoint_generation_conflict", "a generation from this attempt already awaits its mirror")
		}
		return generationPending, nil
	}
	return generationUpload, nil
}

// Called with q.mu held. The published bytes and the delivery slot never
// authorize a replaced execution to advance the resume floor.
func (q *Queue) fileGenerationCopy(j *Job, p checkpointPublication) ([]string, bool) {
	if j == nil || cancelled(j) ||
		j.Attempt != p.Attempt || j.Machine != p.Machine || j.Session != p.Session ||
		(j.State != "running" && j.State != "stopping") {
		return nil, false
	}
	if !j.Spec.localFiles() && (!p.Migration || !j.CheckpointMigration || j.StartedAt != nil || j.State != "running") {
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

func (q *Queue) publishFileGeneration(ctx context.Context, store *FileStore, p checkpointPublication) error {
	state, err := q.fileGenerationState(p)
	if err != nil || state != generationUpload {
		return err
	}
	var seconds float64
	if len(p.Checkpoint.Files) > 0 {
		if err = q.verifyManifest(ctx, p.Checkpoint.Files); err != nil {
			return err
		}
		seconds, err = verifyFileGenerationStore(store, p.Checkpoint)
		if err != nil {
			return err
		}
	}
	return q.updateRequest(ctx, func() error {
		j := q.touchJob(p.ID)
		state, err := q.fileGenerationStateLocked(j, p)
		if err != nil || state != generationUpload {
			return err
		}
		if copy := currentAttemptCopy(j); copy != nil && saveDuration(seconds) > 0 {
			copy.CheckpointSaveSeconds = seconds
		}
		if !q.fileCheckpoints && p.Checkpoint.Generation > 0 {
			return q.acceptCheckpointMirror(j, p)
		}
		q.recordFileGeneration(j, p)
		return nil
	}, nil)
}

func (q *Queue) recordFileGeneration(j *Job, p checkpointPublication) {
	devices, ok := q.fileGenerationCopy(j, p)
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
	state, err := a.Queue.fileGenerationState(p)
	respondOperation(w, state, err, "checkpoint_invalid")
}

var errCheckpointMirrorPending = &HTTPError{Status: http.StatusServiceUnavailable, Code: "checkpoint_mirror_pending", Message: "file generation is waiting for durable NAS delivery"}

func (w Worker) publishFileGeneration(ctx context.Context, j Job) (int64, error) {
	return w.publishFileGenerationWithStopReceipt(ctx, j, "")
}

func (w Worker) publishFileGenerationWithStopReceipt(ctx context.Context, j Job, receipt string) (int64, error) {
	path := attemptCheckpoint(j)
	save, err := readFileGeneration(path)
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
	if err = writeLocalFirstAck(j, save); err != nil {
		return 0, err
	}
	return save.Generation, nil
}

func (w Worker) sendFileGeneration(ctx context.Context, j Job, save FileCheckpoint, migration bool) error {
	p := checkpointPublication{Result: Result{Machine: w.Machine.ID, Session: j.Session, Execution: Execution{ID: j.ID, Attempt: j.Attempt}}, Checkpoint: save, Migration: migration}
	probe := func() (state string, err error) {
		err = w.Client.Call(ctx, "POST", "/api/files/checkpoint/status", p, &state)
		return state, err
	}
	state, err := probe()
	if err != nil {
		return err
	}
	if state == generationUpload {
		if err = w.uploadFileGeneration(withFileStoreAttempt(ctx, j), attemptCheckpoint(j), save); err != nil {
			return err
		}
		if err = w.Client.Call(ctx, "POST", "/api/files/checkpoint", p, nil); err != nil {
			return err
		}
		state, err = probe()
		if err != nil {
			return err
		}
	}
	if state == generationPending {
		return errCheckpointMirrorPending
	}
	if state != generationAccepted {
		return errors.New("file generation acceptance is unconfirmed")
	}
	return nil
}

func (w Worker) uploadFileGeneration(ctx context.Context, path string, save FileCheckpoint) error {
	root, err := os.OpenRoot(path)
	if err != nil {
		return err
	}
	defer root.Close()
	for name, ref := range save.Files {
		f, err := openGenerationFile(root, name, ref)
		if err != nil {
			return err
		}
		// Keep the confined handle open through tus resume. The transport
		// hashes exactly the streamed bytes without taking a second local copy.
		err = errors.Join(w.Client.uploadFileReader(ctx, f, ref, attemptOutputUploadPurpose), f.Close())
		if err != nil {
			return err
		}
	}
	return nil
}

func openGenerationFile(root *os.Root, name string, ref FileRef) (*os.File, error) {
	for parent := filepath.Dir(name); parent != "."; parent = filepath.Dir(parent) {
		st, err := root.Lstat(parent)
		if err != nil {
			return nil, err
		}
		if !st.IsDir() {
			return nil, errors.New("checkpoint ancestor is not a directory")
		}
	}
	st, err := root.Lstat(name)
	if err != nil {
		return nil, err
	}
	if !st.Mode().IsRegular() || st.Size() != ref.SizeBytes {
		return nil, errors.New("checkpoint file type or size mismatch")
	}
	f, err := root.OpenFile(name, os.O_RDONLY|syscall.O_NONBLOCK, 0)
	if err != nil {
		return nil, err
	}
	opened, err := f.Stat()
	if err != nil || !os.SameFile(st, opened) || st.Size() != opened.Size() {
		f.Close()
		return nil, errors.Join(errors.New("checkpoint file changed while opening"), err)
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
		if entry.Type().IsRegular() && (name == checkpointAck || name == checkpointAwait || name == ".myce-writer.lock") {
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
	if err := save.Files.validate(); err != nil {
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
	for name, ref := range save.Files {
		path := filepath.Join(stage, name)
		endpoint := "/api/files/checkpoint/resume/" + ref.SHA256
		if err = w.Client.recoverInputTransfer(ctx, ref, "checkpoint_read", func(c Client) error {
			return c.downloadFile(ctx, ref, path, endpoint)
		}); err != nil {
			return err
		}
	}
	restored, err := readFileGeneration(stage)
	if err != nil {
		return err
	}
	if !reflect.DeepEqual(restored, save) {
		return errors.New("restored checkpoint does not match accepted generation")
	}
	return nil
}

func (a API) checkpointGenerationDownload(w http.ResponseWriter, r *http.Request) {
	r, err := fileStoreSubmissionRequest(r)
	if err != nil {
		respond(w, nil, err)
		return
	}
	owner, ok := r.Context().Value(fileStoreAttemptKey{}).(fileStoreAttempt)
	if !ok || owner.Recovery {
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
					mirrorPath = filepath.Join(fileGenerationMirrorPath(m.Prefix, j.ID, m.Delivery.Attempt), name)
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
	if mirrorPath == "" {
		store.serveBlob(w, r, false)
		return
	}
	if err = serveFileGenerationMirror(w, r, rootPath, mirrorPath, destination, ref); err != nil {
		w.Header().Set("X-Myce-Error-Code", "checkpoint_mirror_unavailable")
		respond(w, nil, &HTTPError{Status: http.StatusServiceUnavailable, Code: "checkpoint_mirror_unavailable", Message: "accepted NAS checkpoint file is unavailable: " + stagingErrorName(err)})
	}
}

func serveFileGenerationMirror(w http.ResponseWriter, r *http.Request, path, name, destination string, ref FileRef) error {
	root, err := os.OpenRoot(path)
	if err != nil {
		return err
	}
	defer root.Close()
	if destination != deliveryRootID(path) {
		if _, err = root.Lstat(filepath.Join(deliveryAliases, destination)); err != nil {
			return errDeliveryDestination
		}
	}
	f, err := openGenerationFile(root, name, ref)
	if err != nil {
		return err
	}
	defer f.Close()
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("ETag", `"`+ref.SHA256+`"`)
	// The worker verifies the downloaded size and digest before exposing
	// the generation. Serving a range does not require rereading the NAS.
	http.ServeContent(w, r, ref.SHA256, time.Time{}, f)
	return nil
}

// A first local save has no timing evidence. Allow cooperative exit without
// a force deadline. Final transfer has its own retry and custody protocol.
const checkpointExitGrace time.Duration = -1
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
	var marker timedFileGeneration
	data, err := readLocalGeneration(attemptCheckpoint(p.job), generationMarker, generationManifestLimit)
	if err == nil {
		marker, _ = decodeTimedFileGeneration(data)
	}
	name := checkpointStopName(p.job)
	if _, err := os.Stat(filepath.Join(p.checkpointStopDir, name)); os.IsNotExist(err) {
		if err := saveWorkerJSON(p.checkpointStopDir, name, marker.Checkpoint.Generation); err != nil {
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
