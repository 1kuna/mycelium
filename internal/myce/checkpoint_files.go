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
	marker, err := readTimedFileGeneration(root)
	return FileCheckpoint{Generation: marker.Checkpoint.Number, Files: marker.Checkpoint.Files}, err
}

func readTimedFileGeneration(root string) (jobfiles.Marker, error) {
	marker, err := jobfiles.ReadMarker(root)
	if errors.Is(err, os.ErrNotExist) {
		marker.Checkpoint.Number = -1
		return marker, nil
	}
	if errors.Is(err, jobfiles.ErrGenerationInvalid) {
		err = checkpointRefusal("checkpoint_generation_invalid", err.Error())
	}
	return marker, err
}

// Called with q.mu held. The published bytes and the delivery slot never
// authorize a replaced execution to advance the resume floor.
func (q *Queue) fileGenerationCopy(j *Job, p checkpointPublication) ([]string, bool) {
	if j == nil || cancelled(j) ||
		j.Attempt != p.Attempt || j.Machine != p.Machine || j.Session != p.Session ||
		(j.State != "running" && j.State != "stopping") {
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
			// An abandoned save is fenced: no later commit from it lands (#2653).
			return copy.AllocatedDevices, !copy.SaveAbandoned
		}
	}
	return nil, false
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
	q := a.Queue
	q.mu.RLock()
	state, err := jobFileGenerationStateLocked(q, q.s.Jobs[p.ID], p)
	q.mu.RUnlock()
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

// A first local save has no timing evidence. Without a queue save deadline
// (an older queue), the worker sets no force deadline of its own. Final
// transfer has its own retry and custody protocol.
const checkpointExitGrace time.Duration = -1
const saveAndExitCapability = "checkpoint_save_and_exit_v1"

func (q *Queue) saveAndExit(j *Job) bool {
	phase, _ := q.saveStop(j)
	return phase == saveStopSaving
}

// saveAndExitAsked reports whether this stop asks the payload to save, before
// the save's deadline is considered, and the machine running it.
func (q *Queue) saveAndExitAsked(j *Job) (*Machine, bool) {
	if j.State != "stopping" || !j.Spec.localFiles() || cancelled(j) || wallTimeStopped(j) {
		return nil, false
	}
	m := q.s.Machines[j.Machine]
	if m == nil || m.Session != j.Session || !slices.Contains(m.Capabilities, saveAndExitCapability) {
		return nil, false
	}
	switch attemptMove(j) {
	case moveUnavailable, moveSleep:
		return nil, false
	case "":
		// A previous queue version may have persisted the stop before takeover.
	default:
		return m, true
	}
	stop := priorityStop(j)
	return m, m.Leaving && j.Reason == maintenanceStopCause || j.YieldPause != nil ||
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

// A cooperative save has one deadline, the queue's (#2653): an absolute
// queue-clock time fixed once on the attempt's copy and never recomputed or
// extended, not even by a later save measurement. It is fixed when the worker
// has the save: when the queue delivers it on the worker's event stream, or
// when the worker echoes the deadline it holds in a check-in. A check-in reply
// alone can be lost, so until one of those happens every reply offers a full
// window from now; the payload's first signal is therefore always the save
// request (TERM), never KILL. Every path (check-in, event, custodian control,
// local leave) then carries that one value, and a worker enforces it in place
// of its own measured timer. The window is what the save needs: writing the
// generation, the acknowledgement of the previous one (a transfer of the same
// bytes), one control turn, and StopGrace as margin and floor.
//
// After the deadline the stop kills. Abandonment, fixed at the same moment as
// the deadline plus the time to transfer the generation again plus StopGrace,
// is a fence: the attempt's copy accepts no further checkpoint commit on any
// path, its release requeues the job at once from the last accepted save
// (even a scarce-host yield, which otherwise waits for its final save), and
// the worker confirms release without waiting on publication. An XPU kernel
// has no provable safe point, so its save keeps waiting, as moveAttempt never
// shortens its deadline either. The stop cause, and so its retry accounting,
// never changes.
type saveStopPhase uint8

const (
	saveStopNone    saveStopPhase = iota // no save is asked
	saveStopSaving                       // the payload may save until the deadline
	saveStopKill                         // the deadline passed: stop now
	saveStopAbandon                      // the final publication had its time too
)

// maxSaveTransfer only keeps implausible measurements from overflowing
// time.Duration arithmetic; real saves are far below it.
const maxSaveTransfer = 24 * time.Hour

// saveStop reports the stop's phase and its deadline: the fixed one, or with
// none fixed yet, the full window a delivery made now would get.
func (q *Queue) saveStop(j *Job) (saveStopPhase, time.Time) {
	m, asked := q.saveAndExitAsked(j)
	if !asked {
		return saveStopNone, time.Time{}
	}
	if xpuAttempt(m, j) {
		return saveStopSaving, time.Time{}
	}
	now := q.clock.Now()
	c := currentAttemptCopy(j)
	if c == nil || c.SaveDeadline == nil {
		return saveStopSaving, now.Add(q.saveWindow(j))
	}
	switch {
	case c.SaveAbandoned || c.SaveAbandonAt != nil && !now.Before(*c.SaveAbandonAt):
		return saveStopAbandon, *c.SaveDeadline
	case !now.Before(*c.SaveDeadline):
		return saveStopKill, *c.SaveDeadline
	}
	return saveStopSaving, *c.SaveDeadline
}

func (q *Queue) saveWindow(j *Job) time.Duration {
	return StopGrace + 2*q.saveTransfer(j) + workerEventPollWindow
}

// fixSaveDeadline fixes the attempt's save deadline once, no later than a full
// window from now. It reports whether it changed the copy.
func (q *Queue) fixSaveDeadline(j *Job, deadline time.Time) bool {
	phase, offered := q.saveStop(j)
	c := currentAttemptCopy(j)
	if phase != saveStopSaving || offered.IsZero() || c == nil || c.SaveDeadline != nil {
		return false
	}
	deadline = minTime(deadline, offered)
	abandon := deadline.Add(q.saveTransfer(j) + StopGrace)
	c = currentAttemptCopy(q.touchJob(j.ID))
	c.SaveDeadline, c.SaveAbandonAt = &deadline, &abandon
	return true
}

// saveAbandoned reports the abandonment fence on one execution's copy.
func saveAbandoned(j *Job, attempt int, machine, session string) bool {
	for _, c := range j.Copies {
		if c.Attempt == attempt && c.Machine == machine && c.Session == session {
			return c.SaveAbandoned
		}
	}
	return false
}

// saveTransfer is the measured time to write the job's checkpoint. It uses
// this job's newest save time, scaled to the size of its newest accepted
// generation, or with no timing for this job, that size at the slowest save
// rate measured on its host. Unknown is zero: the window is then StopGrace.
func (q *Queue) saveTransfer(j *Job) time.Duration {
	size := checkpointBytes(bestFileCheckpoint(j))
	seconds := 0.0
	for i := len(j.Copies) - 1; i >= 0 && seconds == 0; i-- {
		c := j.Copies[i]
		if saveDuration(c.CheckpointSaveSeconds) <= 0 {
			continue
		}
		seconds = c.CheckpointSaveSeconds
		if saved, ok := j.FileCheckpoints[c.Attempt]; ok {
			if b := checkpointBytes(&saved); b > 0 && size > b {
				seconds *= size / b
			}
		}
	}
	if seconds == 0 && size > 0 {
		if rate := q.slowestSaveRate(q.executionHost(j.Machine)); rate > 0 {
			seconds = size / rate
		}
	}
	return min(saveDuration(min(seconds, maxSaveTransfer.Seconds())), maxSaveTransfer)
}

func checkpointBytes(c *FileCheckpoint) float64 {
	if c == nil {
		return 0
	}
	total := 0.0
	for _, f := range c.Files {
		total += float64(max(0, f.SizeBytes))
	}
	return total
}

// slowestSaveRate is the lowest bytes per second of any measured save whose
// generation the queue accepted on this host.
func (q *Queue) slowestSaveRate(host string) float64 {
	rate := 0.0
	for _, j := range q.s.Jobs {
		for _, c := range j.Copies {
			saved, ok := j.FileCheckpoints[c.Attempt]
			if !ok || saveDuration(c.CheckpointSaveSeconds) <= 0 || q.executionHost(c.Machine) != host {
				continue
			}
			if b := checkpointBytes(&saved); b > 0 {
				if r := b / c.CheckpointSaveSeconds; rate == 0 || r < rate {
					rate = r
				}
			}
		}
	}
	return rate
}

func (q *Queue) stoppingAttemptDirective(j *Job) AttemptDirective {
	phase, deadline := q.saveStop(j)
	now := q.clock.Now()
	d := AttemptDirective{
		Execution: Execution{ID: j.ID, Attempt: j.Attempt},
		Session:   j.Session, Stop: true, UserCancel: cancelled(j), PriorityStop: priorityStop(j),
		MoveReason: attemptMove(j), SaveAndExit: phase == saveStopSaving, Kill: phase == saveStopNone && expired(j.StopAt, now),
		GraceSeconds: max(0, j.StopAt.Sub(now).Seconds()),
	}
	switch phase {
	case saveStopSaving:
		if !deadline.IsZero() {
			d.SaveDeadline, d.GraceSeconds = &deadline, deadline.Sub(now).Seconds()
		}
	case saveStopKill:
		d.Kill = true
	case saveStopAbandon:
		d.Kill, d.AbandonFinalSave = true, true
		if c := currentAttemptCopy(j); c != nil && !c.SaveAbandoned {
			currentAttemptCopy(q.touchJob(j.ID)).SaveAbandoned = true
		}
	}
	return d
}
