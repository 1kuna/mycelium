package myce

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
)

const (
	modelSnapshotResumeCapability = "model_snapshot_resume_v1"
	modelSnapshotResumeHold       = "model_snapshot_resume_missing"
)

func missingModelSnapshotCapability(s Spec, m *Machine) string {
	if len(s.ModelSnapshots) == 0 {
		return ""
	}
	if m == nil || !contains(m.Capabilities, modelSnapshotsCapability) {
		return modelSnapshotsCapability
	}
	if s.Resumable && !contains(m.Capabilities, modelSnapshotResumeCapability) {
		return modelSnapshotResumeCapability
	}
	return ""
}

// Capabilities can change when an enrolled worker upgrades or its owner
// configures it. Physical target compatibility is evaluated separately.
func workerCapabilityHold(s Spec, m *Machine) *Hold {
	if h := workerMemoryHold(m); h != nil {
		return h
	}
	if capability := missingModelSnapshotCapability(s, m); capability != "" {
		return &Hold{Kind: "worker_capability_pending", Owner: ownerOperator, Reason: "waiting for a worker capability",
			Detail: capability, Clears: "a compatible worker reports the required capability",
			Next: "upgrade or configure an eligible worker"}
	}
	return nil
}

// ModelSnapshotResumeMissing names the binding and, when known, the exact
// cache identity required by the checkpoint.
type ModelSnapshotResumeMissing struct {
	Name     string `json:"name"`
	Identity string `json:"identity,omitempty"`
}

func (e *ModelSnapshotResumeMissing) Error() string {
	if e.Identity == "" {
		return fmt.Sprintf("checkpoint attempt has no recoverable model manifest evidence for %s", e.Name)
	}
	return fmt.Sprintf("checkpoint requires model snapshot %s with manifest %s, which could not be verified", e.Name, e.Identity)
}

func missingModelSnapshotResume(j *Job, r Result) *ModelSnapshotResumeMissing {
	e := r.ModelSnapshotResumeMissing
	if e == nil || !j.Spec.Resumable || j.Attempt <= 1 || j.StartedAt != nil || r.ExecutionCause == nil ||
		r.ExecutionCause.Predicate != modelSnapshotResumeHold || !provenPrelaunchRefusal(j, r) {
		return nil
	}
	if _, ok := j.Spec.ModelSnapshots[e.Name]; !ok || e.Identity != "" && !sha256Name.MatchString(e.Identity) {
		return nil
	}
	if expected := j.ResolvedModelSnapshots[e.Name]; expected != "" && e.Identity != expected {
		return nil
	}
	return e
}

// Started fences the command itself, so even a worker lost immediately after
// gate release leaves a durable identity before its first possible save.
func retainResolvedModelSnapshots(j *Job, m *Machine, staged map[string]string) error {
	if !j.Spec.Resumable || len(j.Spec.ModelSnapshots) == 0 {
		return nil
	}
	if len(staged) == 0 && len(j.ResolvedModelSnapshots) == 0 && !contains(m.Capabilities, modelSnapshotResumeCapability) {
		// An already in-flight adjacent-release attempt can finish starting.
		return nil
	}
	if len(staged) != len(j.Spec.ModelSnapshots) {
		return ErrStale
	}
	for name := range j.Spec.ModelSnapshots {
		if !sha256Name.MatchString(staged[name]) {
			return ErrStale
		}
	}
	if len(j.ResolvedModelSnapshots) > 0 && !maps.Equal(j.ResolvedModelSnapshots, staged) {
		return ErrStale
	}
	j.ResolvedModelSnapshots = maps.Clone(staged)
	return nil
}

func (w Worker) prepareModelSnapshotResume(ctx context.Context, s *workerStore, j *Job) error {
	if !j.Spec.Resumable || len(j.Spec.ModelSnapshots) == 0 {
		return nil
	}
	j.stagedModelSnapshots = make(map[string]string, len(j.Spec.ModelSnapshots))
	if len(j.ResolvedModelSnapshots) > 0 || j.Attempt <= 1 {
		return nil
	}
	var writer int
	if j.FileTransport {
		if j.ResumeFiles == nil {
			return nil
		}
		writer = fileCheckpointModelWriter(j)
	} else {
		source, err := s.modelCheckpointSource.runBounded(ctx, attemptCheckpoint(*j), func() (checkpointCopySource, error) {
			return selectCheckpointCopySource(*j)
		}, false)
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("%w: locate checkpoint model manifest: %v", errWorkerCheckpoint, err)
		}
		if err != nil {
			source = checkpointCopySource{path: j.Checkpoint, generation: -1}
		}
		j.legacyModelSource = &source
		if source.generation < 0 || belowCheckpointFloor(j, source.generation) {
			return nil
		}
		writer = checkpointModelWriter(j, source.generation, source.attempt, source.tied)
	}
	keys := w.legacyCheckpointModelSnapshots(s.dir, j, writer)
	for _, name := range slices.Sorted(maps.Keys(j.Spec.ModelSnapshots)) {
		if keys[name] == "" {
			return &ModelSnapshotResumeMissing{Name: name}
		}
	}
	j.ResolvedModelSnapshots = keys
	return nil
}

func fileCheckpointModelWriter(j *Job) int {
	attempt, save := bestFileCheckpointAttempt(j)
	if save == nil {
		return 0
	}
	tied := false
	for prior, other := range j.FileCheckpoints {
		if prior != attempt && save.Generation == other.Generation {
			tied = true
			break
		}
	}
	return checkpointModelWriter(j, save.Generation, attempt, tied)
}

// An interrupted attempt can publish a copy of the accepted generation.
// Prefer its recorded writer. An unrecorded tie cannot establish authorship.
func checkpointModelWriter(j *Job, generation int64, attempt int, tied bool) int {
	if origin := j.CheckpointTarget; origin != nil && origin.Generation > 0 && origin.Generation == generation {
		return origin.Attempt
	}
	if tied {
		return 0
	}
	return attempt
}

// Before the start-gate receipt, only the checkpoint writer has legacy
// usage evidence. Prefer it when eligible. Other routes can still give the
// consumer an actionable hold.
func modelResumeWriter(j *Job) string {
	if !j.Spec.Resumable || len(j.Spec.ModelSnapshots) == 0 || len(j.ResolvedModelSnapshots) > 0 || len(j.Copies) == 0 {
		return ""
	}
	var writer int
	if j.FileTransport {
		writer = fileCheckpointModelWriter(j)
	} else if c := j.CheckpointTarget; c != nil {
		writer = c.Attempt
	}
	for _, copy := range j.Copies {
		if copy.Attempt == writer && copy.ReleaseConfirmed {
			return copy.Machine
		}
	}
	return ""
}

// Older releases retained a cache-use receipt and a release result linked by
// the worker's attempt spool. Require that exact chain for legacy resumes.
// Merely finding a declaration or a superset in the cache proves no usage.
func (w Worker) legacyCheckpointModelSnapshots(dir string, j *Job, writer int) map[string]string {
	copyIndex := slices.IndexFunc(j.Copies, func(c Copy) bool {
		return writer > 0 && writer < j.Attempt && c.Attempt == writer && c.Machine == w.Machine.ID && c.ReleaseConfirmed
	})
	if copyIndex < 0 || w.modelSnapshots == nil {
		return nil
	}
	copy := j.Copies[copyIndex]
	paths, err := filepath.Glob(filepath.Join(dir, "state-attempt-*.json"))
	if err != nil {
		return nil
	}
	keys := map[string]string{}
	ambiguous := map[string]bool{}
	for _, path := range append(paths, filepath.Join(dir, "legacy-state.json")) {
		old := workerStore{dir: dir, stateName: filepath.Base(path)}
		if readCustodianJSON(dir, old.stateName, &old.state) != nil || old.state.Session != copy.Session || !validCustodianID(old.state.Identity) {
			continue
		}
		var result Result
		if readCustodianJSON(dir, old.state.Identity+".result.json", &result) != nil || result.ID != j.ID ||
			result.Attempt != writer || result.Machine != copy.Machine || result.Session != copy.Session || result.ReleasePending {
			continue
		}
		owner := &old
		if validCustodianID(old.state.Custodian) {
			owner = &workerStore{dir: dir, stateName: custodianName(old.state.Custodian, "state")}
		}
		uses, err := owner.readSharedInputUses()
		if err != nil {
			return nil
		}
		for _, use := range uses {
			if use.Root != w.modelSnapshots.cache.Root {
				continue
			}
			matched := false
			for name, model := range j.Spec.ModelSnapshots {
				if !sha256Name.MatchString(use.Key) || !legacySnapshotMatches(use.Root, use.Key, model) {
					continue
				}
				matched = true
				if keys[name] != "" && keys[name] != use.Key {
					ambiguous[name] = true
				}
				keys[name] = use.Key
			}
			if !matched {
				// The receipt may include multiple staging tries before
				// Started. An unknown key leaves the actual tree ambiguous.
				return nil
			}
		}
	}
	for name := range ambiguous {
		delete(keys, name)
	}
	return keys
}

func legacySnapshotMatches(root, key string, model ModelSnapshot) bool {
	dir := filepath.Join(root, key)
	var entry sharedEntry
	if readCustodianJSON(dir, "ready.json", &entry) != nil || entry.Recovery == nil || entry.Recovery.Input.key() != key {
		return false
	}
	id := snapshotIdentity(model)
	if recorded := entry.Recovery.Model; recorded != nil && snapshotIdentity(*recorded) == id {
		return true
	}
	for _, name := range []string{modelSnapshotRecordName(id), legacyModelSnapshotRecordName} {
		var record modelSnapshotRecord
		if readCustodianJSON(dir, name, &record) == nil && snapshotIdentity(record.Snapshot) == id && record.Input.key() == key {
			return true
		}
	}
	return false
}
