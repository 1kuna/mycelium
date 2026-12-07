package myce

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"syscall"

	"mycelium/internal/jobfiles"
)

const localFirstProtocol = "checkpoint-local-first-v1"
const localFilesProtocol = "checkpoint-local-files-v1"
const generationMarker = "generation.json"
const checkpointAck = ".myce-accepted.json"

func (s Spec) localFiles() bool { return s.CheckpointPolicy == "local_files" }
func (s Spec) localFirst() bool { return s.CheckpointPolicy == "local_first" || s.localFiles() }
func (s Spec) checkpointProtocol() string {
	if s.localFiles() {
		return localFilesProtocol
	}
	return localFirstProtocol
}
func checkpointRefusal(code, message string) error {
	return &HTTPError{Status: 400, Code: code, Message: message}
}

// New submissions use only local_files (MY-73). Retained work in the
// local_first and implicit layouts converts to it on its next start
// (checkpoint_migration.go); that reader goes in the next release.
func validateCheckpointPolicy(s Spec) error {
	individual := s.Resumable && !s.extensionJob() && s.FanOut == nil && s.After == nil && s.WorkerData == ""
	if individual && s.localFiles() || !individual && s.CheckpointPolicy == "" {
		return nil
	}
	return rejectFieldRule("checkpoint_policy_unsupported", errors.New("a resumable individual plain command declares advanced.checkpoint: local_files; other jobs declare no checkpoint"))
}

type checkpointGeneration struct {
	Protocol   string         `json:"protocol"`
	Checkpoint FileCheckpoint `json:"myce_checkpoint"`
}

// v1 deliberately admits one self-contained JSON payload, bounded by the
// existing 1 MiB metadata contract. Binary/multi-file saves need a separately
// qualified allocation/custody protocol; never fall back to directory capture.
func decodeGeneration(data []byte) (checkpointGeneration, error) {
	var g checkpointGeneration
	if len(data) > 1<<20 || json.Unmarshal(data, &g) != nil || g.Protocol != localFirstProtocol || g.Checkpoint.Generation <= 0 || len(g.Checkpoint.Files) != 1 || g.Checkpoint.Files.Validate() != nil {
		return g, checkpointRefusal("checkpoint_generation_invalid", "expected a complete local-first-v1 generation manifest")
	}
	for name, ref := range g.Checkpoint.Files {
		if name != fmt.Sprintf("generation-%d.json", g.Checkpoint.Generation) || ref.SizeBytes > 1<<20 {
			return g, checkpointRefusal("checkpoint_protocol_unsupported", "v1 supports one self-contained JSON payload of at most 1 MiB")
		}
	}
	return g, nil
}

func writeLocalFirstAck(j Job, save FileCheckpoint) error {
	return writeCheckpointAck(attemptCheckpoint(j), j.Spec.checkpointProtocol(), save)
}

type checkpointAcknowledgement struct {
	Protocol   string  `json:"protocol"`
	Generation int64   `json:"generation"`
	Marker     FileRef `json:"marker"`
}

func writeCheckpointAck(root, protocol string, save FileCheckpoint) error {
	return jobfiles.WriteGenerationAck(root, protocol, jobFileGeneration(save))
}

// CheckpointMirror retains NAS custody independently of compute and later
// attempts. The queue accepts the generation after its NAS copy verifies.
type CheckpointMirror struct {
	Checkpoint FileCheckpoint  `json:"checkpoint"`
	Delivery   *OutputDelivery `json:"delivery"`
	Prefix     string          `json:"prefix"`
}

func (q *Queue) acceptCheckpointMirror(j *Job, p checkpointPublication) error {
	if q.fileCheckpoints {
		return nil
	} // No configured NAS: queue is authoritative.
	key := checkpointMirrorKey(p.Attempt, p.Checkpoint.Generation)
	if prior := j.CheckpointMirrors[key]; prior != nil {
		if !reflect.DeepEqual(prior.Checkpoint, p.Checkpoint) || prior.Delivery.Machine != p.Machine || prior.Delivery.Session != p.Session {
			return ErrStale
		}
		return nil
	}
	m, err := q.newCheckpointMirror(j, p)
	if err != nil {
		return err
	}
	if j.CheckpointMirrors == nil {
		j.CheckpointMirrors = map[string]*CheckpointMirror{}
	}
	j.CheckpointMirrors[key] = m
	return nil
}

func (q *Queue) newCheckpointMirror(j *Job, p checkpointPublication) (*CheckpointMirror, error) {
	rel, err := filepath.Rel(q.root, j.Checkpoint)
	if err != nil || !safeRelative(filepath.ToSlash(rel)) {
		return nil, ErrStale
	}
	storage := "local-first"
	if p.Direct {
		// Legacy discovery skips output at the job root. An unaccepted NAS
		// publication must never be selected as a legacy resume source.
		storage = "output/.myce-checkpoints"
	}
	prefix := filepath.ToSlash(filepath.Join(rel, storage, strconv.FormatInt(p.Checkpoint.Generation, 10)))
	protocol := j.Spec.checkpointProtocol()
	if p.Migration {
		protocol = localFilesProtocol
	}
	m := &CheckpointMirror{Checkpoint: p.Checkpoint, Prefix: prefix, Delivery: &OutputDelivery{Kind: protocol, Generation: p.Checkpoint.Generation, DestinationID: deliveryRootID(q.root), Execution: p.Execution, Machine: p.Machine, Session: p.Session, State: "pending", PendingAt: q.clock.Now()}}
	if protocol == localFilesProtocol {
		m.Delivery.Bytes = manifestDiskBytes(p.Checkpoint.Files)
	}
	view := checkpointMirrorJob(j, m)
	m.Delivery.ManifestSHA256 = deliveryDigest(*view)
	return m, nil
}
func checkpointMirrorKey(attempt int, generation int64) string {
	return strconv.Itoa(attempt) + "-" + strconv.FormatInt(generation, 10)
}
func isCheckpointMirror(d *OutputDelivery) bool {
	return d != nil && (d.Kind == localFirstProtocol || d.Kind == localFilesProtocol)
}
func checkpointMirrorJob(j *Job, m *CheckpointMirror) *Job {
	outputs := map[string]string{}
	for name := range m.Checkpoint.Files {
		outputs[name] = m.Prefix
	}
	return &Job{ID: j.ID, Attempt: m.Delivery.Attempt, Machine: m.Delivery.Machine, Session: m.Delivery.Session, State: "succeeded", Spec: Spec{Outputs: outputs}, OutputRefs: m.Checkpoint.Files, mirror: m.Delivery}
}
func checkpointMirrorsPending(j *Job) bool {
	for _, m := range j.CheckpointMirrors {
		if m.Delivery.State != "verified" {
			return true
		}
	}
	return false
}
func (q *Queue) deliveryJobs() []*Job {
	var jobs []*Job
	for _, j := range q.liveJobs() {
		for _, m := range j.CheckpointMirrors {
			if m.Delivery.State != "verified" {
				jobs = append(jobs, checkpointMirrorJob(j, m))
			}
		}
	}
	return jobs
}
func (q *Queue) touchDelivery(snapshot *Job) *Job { return q.deliveryView(snapshot, true) }
func (q *Queue) deliveryView(snapshot *Job, touch bool) *Job {
	j := q.s.Jobs[snapshot.ID]
	if touch {
		j = q.touchJob(snapshot.ID)
	}
	if j == nil || !isCheckpointMirror(snapshot.mirror) {
		return j
	}
	key := checkpointMirrorKey(snapshot.Attempt, snapshot.mirror.Generation)
	m := j.CheckpointMirrors[key]
	if m == nil {
		return nil
	}
	return checkpointMirrorJob(j, m)
}
func (q *Queue) deliveryPath(j *Job) string {
	if isCheckpointMirror(j.mirror) {
		return q.root
	}
	return ""
}

func localFirstProgress(root string) (int64, error) {
	data, err := readLocalGeneration(root, generationMarker, 1<<20)
	if os.IsNotExist(err) {
		return -1, nil
	}
	if err != nil {
		return -1, err
	}
	g, err := decodeGeneration(data)
	if err != nil {
		return -1, err
	}
	return g.Checkpoint.Generation, nil
}

// Bound the actual read, not just a racy metadata size. Published v1 files are
// single basenames; os.Root confines a replacement symlink, and SameFile plus
// Lstat refuses it before interpreting content.
func readLocalGeneration(root, name string, limit int64) ([]byte, error) {
	r, err := os.OpenRoot(root)
	if err != nil {
		return nil, err
	}
	defer r.Close()
	return readGenerationRecord(r, name, limit)
}

func readGenerationRecord(r *os.Root, name string, limit int64) ([]byte, error) {
	st, err := r.Lstat(name)
	if err != nil {
		return nil, err
	}
	if !st.Mode().IsRegular() || st.Size() > limit {
		return nil, checkpointRefusal("checkpoint_generation_invalid", "generation file must be regular and fit its manifest")
	}
	f, err := r.OpenFile(name, os.O_RDONLY|syscall.O_NONBLOCK, 0)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	opened, err := f.Stat()
	if err != nil {
		return nil, err
	}
	if !os.SameFile(st, opened) {
		return nil, checkpointRefusal("checkpoint_generation_invalid", "generation file changed during capture")
	}
	data, err := io.ReadAll(io.LimitReader(f, limit+1))
	if err != nil {
		return nil, err
	}
	if int64(len(data)) > limit {
		return nil, checkpointRefusal("checkpoint_generation_invalid", "generation grew during capture")
	}
	return data, nil
}
