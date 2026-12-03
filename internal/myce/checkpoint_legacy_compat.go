package myce

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"

	"mycelium/internal/jobfiles"
)

// Legacy workers may finish the attempt they already own during a rolling
// upgrade. Only migration and local-files writers create canonical generations.
func (q *Queue) publishLegacyCheckpoint(ctx context.Context, p checkpointPublication, localFirst bool) error {
	if p.Checkpoint.Generation < 0 || len(p.Checkpoint.Files) == 0 {
		return errors.New("checkpoint requires a complete save")
	}
	if err := q.verifyManifest(ctx, p.Checkpoint.Files); err != nil {
		return err
	}
	if localFirst {
		if err := verifyLocalFirstStore(q.files, p.Checkpoint); err != nil {
			return err
		}
	}
	generation := int64(-1)
	for name, ref := range p.Checkpoint.Files {
		generation = max(generation, 0)
		if strings.HasSuffix(name, ".json") {
			if ref.SizeBytes > 1<<20 {
				return errors.New("checkpoint JSON metadata exceeds 1 MiB")
			}
			q.files.restoreMissing(ref.SHA256)
			data, err := os.ReadFile(q.files.blob(ref))
			if err != nil {
				return err
			}
			var save map[string]json.RawMessage
			if json.Unmarshal(data, &save) == nil && save["myce_checkpoint"] != nil {
				var meta struct {
					Generation json.RawMessage `json:"generation"`
				}
				if json.Unmarshal(save["myce_checkpoint"], &meta) == nil && meta.Generation != nil {
					var g int64
					if json.Unmarshal(meta.Generation, &g) != nil || g <= 0 {
						return errInvalidCheckpointGeneration
					}
					generation = max(generation, g)
				}
			}
		}
	}
	if generation != p.Checkpoint.Generation {
		return errors.New("checkpoint generation does not match saved bytes")
	}
	return q.updateRequest(ctx, func() error {
		j := q.touchJob(p.ID)
		if j == nil || !j.FileTransport || !j.Spec.Resumable || terminal(j.State) || cancelled(j) {
			return ErrStale
		}

		if j.CheckpointMigration || j.Spec.localFiles() {
			return ErrStale
		}
		if localFirst && (q.s.Machines[p.Machine] == nil || q.s.Machines[p.Machine].Session != p.Session) {
			return ErrStale
		}
		if localFirst && (j.Attempt != p.Attempt || j.Machine != p.Machine || j.Session != p.Session || (j.State != "running" && j.State != "stopping")) {
			return ErrStale
		}
		allowed := false
		var devices []string
		for _, copy := range j.Copies {
			if copy.Attempt == p.Attempt && copy.Machine == p.Machine && copy.Session == p.Session && (copy.Recoverable || j.Attempt == p.Attempt && j.Machine == p.Machine && j.Session == p.Session) {
				allowed, devices = true, copy.AllocatedDevices
			}
		}
		if !allowed {
			return ErrStale
		}
		old, ok := j.FileCheckpoints[p.Attempt]
		if ok && p.Checkpoint.Generation < old.Generation {
			return errors.New("checkpoint generation moved backwards")
		}
		if ok && p.Checkpoint.Generation == old.Generation && !reflect.DeepEqual(old.Files, p.Checkpoint.Files) {
			return errors.New("checkpoint generation reused with different bytes")
		}
		if j.FileCheckpoints == nil {
			j.FileCheckpoints = map[int]FileCheckpoint{}
		}
		if localFirst {
			if best := bestFileCheckpoint(j); best != nil {
				if p.Checkpoint.Generation < best.Generation {
					return ErrStale
				}
				if p.Checkpoint.Generation == best.Generation && !reflect.DeepEqual(best.Files, p.Checkpoint.Files) {
					return checkpointRefusal("checkpoint_generation_conflict", "accepted generation cannot change bytes")
				}
			}
			if err := q.acceptCheckpointMirror(j, p); err != nil {
				return err
			}
		}
		j.FileCheckpoints[p.Attempt] = p.Checkpoint
		noteCheckpointTarget(j, allocationMachine(q.s.Machines[p.Machine], devices), p.Attempt, p.Checkpoint.Generation)
		return nil
	})

}
func verifyLocalFirstStore(store *FileStore, save FileCheckpoint) error {
	ref, ok := save.Files[generationMarker]
	if !ok || ref.SizeBytes > 1<<20 {
		return checkpointRefusal("checkpoint_generation_invalid", "generation manifest missing")
	}
	store.restoreMissing(ref.SHA256)
	data, err := os.ReadFile(store.blob(ref))
	if err != nil {
		return err
	}
	g, err := decodeGeneration(data)
	if err != nil {
		return err
	}
	expected := g.Checkpoint.Files
	expected[generationMarker] = ref
	if save.Generation != g.Checkpoint.Generation || !reflect.DeepEqual(save.Files, expected) {
		return checkpointRefusal("checkpoint_generation_invalid", "generation does not match immutable manifest")
	}
	// Check the payload's own sequence, not only the manifest's claim.
	for name, ref := range g.Checkpoint.Files {
		if name == generationMarker {
			continue
		}
		store.restoreMissing(ref.SHA256)
		data, err = os.ReadFile(store.blob(ref))
		if err != nil {
			return err
		}
		var payload struct {
			Meta struct {
				Generation int64 `json:"generation"`
			} `json:"myce_checkpoint"`
			Value json.RawMessage `json:"value"`
		}
		if json.Unmarshal(data, &payload) != nil || payload.Meta.Generation != save.Generation || payload.Value == nil {
			return checkpointRefusal("checkpoint_generation_invalid", "payload generation mismatch")
		}
	}
	return nil
}

func captureLegacyCheckpoint(ctx context.Context, root, parent, layout string, observers ...*storageObserver) (string, FileCheckpoint, error) {
	// The worker-local attempt folder exists from preparation onward. Without
	// it the command never ran and has nothing to publish (#2685).
	if _, err := os.Lstat(root); errors.Is(err, os.ErrNotExist) {
		return "", FileCheckpoint{Generation: -1}, nil
	}
	generation, err := jobfiles.ReadLegacy(ctx, root, layout, false)
	if errors.Is(err, os.ErrNotExist) && layout == jobfiles.LegacyLocalFirst {
		// A missing or torn marker cannot authorize a legacy directory scan.
		entries, readErr := os.ReadDir(root)
		if readErr != nil && !errors.Is(readErr, os.ErrNotExist) {
			return "", FileCheckpoint{}, readErr
		}
		for _, entry := range entries {
			if filepath.Ext(entry.Name()) == ".json" {
				return "", FileCheckpoint{}, checkpointRefusal("checkpoint_protocol_unsupported", "save must publish generation.json")
			}
		}
		return "", FileCheckpoint{Generation: -1}, nil
	}
	if err != nil {
		return "", FileCheckpoint{}, err
	}
	if generation.Number < 0 {
		return "", FileCheckpoint{Generation: -1}, nil
	}
	stage, err := os.MkdirTemp(parent, ".file-checkpoint-")
	if err != nil {
		return "", FileCheckpoint{}, err
	}
	err = jobfiles.CaptureLegacy(ctx, root, stage, layout, generation)
	for _, observer := range observers {
		observer.sample()
	}
	if err != nil {
		return "", FileCheckpoint{}, errors.Join(err, RemoveOwnedTree(stage))
	}
	return stage, FileCheckpoint{Generation: generation.Number, Files: generation.Files}, nil
}

func (w Worker) publishLegacyFileCheckpoint(ctx context.Context, j Job, parent string) (int64, error) {
	// Publication is attempt-owned allocation, outside payload write grants.
	// Scan the entire root, including temporary copies, rather than named files.
	stagingRoot := attemptPublicationRoot(j, parent)
	if err := os.MkdirAll(stagingRoot, 0700); err != nil {
		return 0, err
	}
	layout := checkpointAppLayout(j)
	stage, save, err := captureLegacyCheckpoint(ctx, attemptCheckpoint(j), stagingRoot, layout, w.storageObserver)
	if err != nil {
		return 0, err
	}
	if stage == "" {
		return 0, nil
	}
	defer func() {
		w.storageObserver.sample()
		_ = RemoveOwnedTree(stage)
	}()
	ctx = withFileStoreAttempt(ctx, j)
	for name, ref := range save.Files {
		if err = w.Client.retryCheckpointTransfer(ctx, func(c Client) error {
			return c.UploadFile(ctx, filepath.Join(stage, name), ref)
		}); err != nil {
			return 0, err
		}
	}
	p := checkpointPublication{Result: Result{Machine: w.Machine.ID, Session: j.Session, Execution: Execution{ID: j.ID, Attempt: j.Attempt}}, Checkpoint: save}
	err = w.Client.retryCheckpointTransfer(ctx, func(c Client) error {
		return c.Call(ctx, "POST", "/api/files/checkpoint", p, nil)
	})
	if err != nil {
		return 0, err
	}
	if j.Spec.localFirst() {
		if err = writeLocalFirstAck(j, save); err != nil {
			return 0, err
		}
	}
	return save.Generation, nil
}
