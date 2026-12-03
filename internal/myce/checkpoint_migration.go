package myce

import (
	"context"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strings"

	"mycelium/internal/jobfiles"
)

const checkpointMigrationCapability = "checkpoint_migration_v1"
const implicitCheckpointLayout = "implicit"
const legacyCheckpointFiles = "legacy"

var errCheckpointMigrationDeferred = errors.New("checkpoint migration will publish to NAS after Started")

func checkpointResumeRequested(j *Job) bool {
	return j.PauseRevision > 0 || len(j.FileCheckpoints) > 0 || j.CheckpointTarget != nil
}

func preservesLegacyCheckpoint(j *Job, old *FileCheckpoint, save FileCheckpoint) bool {
	if old == nil {
		return !belowCheckpointFloor(j, save.Generation)
	}
	if save.Generation != max(1, old.Generation) {
		return false
	}
	return jobfiles.SameLegacyPayload(jobFileGeneration(*old), jobFileGeneration(save))
}

func localCheckpointRoot(stateDir string, j Job) string {
	return filepath.Join(stateDir, "local-checkpoints", j.ID, fmt.Sprint(j.Attempt))
}

func checkpointAppLayout(j Job) string {
	if j.Spec.CheckpointPolicy == "local_first" {
		return "local_first"
	}
	return implicitCheckpointLayout
}

func checkpointAppDirectory(j Job) string {
	return filepath.Join(attemptCheckpoint(j), ".legacy-writer")
}

// A legacy command may read or write the checkpoint directory directly. Keep
// those names and bytes visible, while the worker publishes the canonical
// generation using the same path as every other worker-local checkpoint.
func (w Worker) prepareCheckpointApp(ctx context.Context, j Job) (string, error) {
	dest := checkpointAppDirectory(j)
	if info, err := os.Lstat(dest); err == nil {
		if !info.IsDir() {
			return "", errors.New("legacy checkpoint view is not a directory")
		}
		return dest, nil
	} else if !errors.Is(err, os.ErrNotExist) {
		return "", err
	}
	root := attemptCheckpoint(j)
	stage, err := os.MkdirTemp(root, ".legacy-*.tmp")
	if err != nil {
		return "", err
	}
	defer RemoveOwnedTree(stage)
	save, err := readFileGeneration(root)
	if err != nil {
		return "", err
	}
	if save.Generation > 0 {
		prefix := generationDirectory(save.Generation) + "/" + legacyCheckpointFiles + "/"
		files := FileManifest{}
		for name, ref := range save.Files {
			if legacy, ok := strings.CutPrefix(name, prefix); ok {
				files[legacy] = ref
			}
		}
		if len(files) == 0 {
			return "", errors.New("migrated checkpoint lacks application files")
		}
		release, err := w.diskBudget.reserve(ctx, stage, manifestDiskBytes(files), 0)
		if err != nil {
			return "", err
		}
		defer release()
		if err := jobfiles.MaterializeFiles(ctx, filepath.Join(root, prefix), stage, files); err != nil {
			return "", err
		}
		if j.LegacyCheckpointLayout == "local_first" {
			if err := writeCheckpointAck(stage, localFirstProtocol, FileCheckpoint{Generation: save.Generation, Files: files}); err != nil {
				return "", err
			}
		}
	}
	if err := syncModelDirectory(stage); err != nil {
		return "", err
	}
	if err := renameStoragePath(ctx, stage, dest); err != nil {
		return "", err
	}
	return dest, syncWorkerDir(root)
}

func (w Worker) migrateLegacyCheckpoint(ctx context.Context, old Job, stateDir string) (string, error) {
	local := old
	local.Checkpoint = localCheckpointRoot(stateDir, old)
	dest := attemptCheckpoint(local)
	if info, err := os.Lstat(dest); errors.Is(err, os.ErrNotExist) {
		if err := w.prepareMigratedCheckpoint(ctx, old, local, stateDir); err != nil {
			return "", err
		}
	} else if err != nil {
		return "", err
	} else if !info.IsDir() {
		return "", errors.New("invalid migrated checkpoint directory")
	}
	save, err := sendingFileGeneration(dest)
	if err != nil {
		return "", err
	}
	if save.Generation < 0 {
		save = FileCheckpoint{}
	}
	return dest, w.sendFileGeneration(ctx, local, save, true)
}

func (w Worker) prepareMigratedCheckpoint(ctx context.Context, old, local Job, stateDir string) error {
	if !modelRootLocalFilesystem(stateDir) {
		return checkpointRefusal("checkpoint_storage_unsupported", "checkpoint migration requires local worker storage")
	}
	if err := os.MkdirAll(local.Checkpoint, 0700); err != nil {
		return err
	}
	stage, err := os.MkdirTemp(local.Checkpoint, ".migration-*.tmp")
	if err != nil {
		return err
	}
	defer RemoveOwnedTree(stage)
	var captured string
	save := FileCheckpoint{Generation: -1}
	if old.FileTransport && old.ResumeFiles != nil {
		// Take the exact accepted bytes through the regular file-store reader.
		// The queue and the legacy attempt directory remain untouched.
		source := old
		source.Checkpoint = filepath.Join(stage, "source")
		captured, err = w.prepareFileCheckpoint(ctx, source, stateDir)
		if err != nil {
			return err
		}
		save = *old.ResumeFiles
		if old.Spec.localFirst() {
			if err := os.Remove(filepath.Join(captured, checkpointAck)); err != nil && !errors.Is(err, os.ErrNotExist) {
				return err
			}
		}
	} else if !old.FileTransport {
		source, err := selectCheckpointCopySource(old)
		if old.legacyModelSource != nil && (err != nil || source != *old.legacyModelSource) {
			return errors.Join(errors.New("legacy checkpoint source changed during model preparation"), err)
		}
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
		if err == nil && source.generation >= 0 {
			legacy, err := jobfiles.ReadLegacy(ctx, source.path, jobfiles.LegacyImplicit, source.path == old.Checkpoint)
			if err != nil {
				return err
			}
			if legacy.Number != source.generation {
				return checkpointRefusal("checkpoint_generation_invalid", "legacy checkpoint changed during migration")
			}
			save = FileCheckpoint{Generation: legacy.Number, Files: legacy.Files}
			if belowCheckpointFloor(&old, save.Generation) {
				return &CheckpointFloorMissing{Required: checkpointResumeFloor(&old), Observed: save.Generation}
			}
			release, err := w.diskBudget.reserve(ctx, stage, manifestDiskBytes(save.Files), 0)
			if err != nil {
				return err
			}
			defer release()
			if _, err := jobfiles.ConvertLegacy(ctx, source.path, stage, jobfiles.LegacyImplicit, legacy); err != nil {
				return err
			}
		}
	}
	if belowCheckpointFloor(&old, save.Generation) {
		return &CheckpointFloorMissing{Required: checkpointResumeFloor(&old), Observed: save.Generation}
	}
	if captured != "" {
		if err := stageConvertedGeneration(ctx, stage, captured, save, max(1, save.Generation), checkpointAppLayout(old)); err != nil {
			return err
		}
		if err := RemoveOwnedTree(filepath.Join(stage, "source")); err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
	}
	if err := renameStoragePath(ctx, stage, attemptCheckpoint(local)); err != nil {
		return err
	}
	return syncWorkerDir(local.Checkpoint)
}

func (w Worker) publishCompatibleCheckpoint(ctx context.Context, j Job) (int64, error) {
	root, view := attemptCheckpoint(j), checkpointAppDirectory(j)
	// Preparation creates the writer's view before launch. Without it the
	// command never ran and wrote nothing to convert (#2685).
	if _, err := os.Lstat(view); errors.Is(err, os.ErrNotExist) {
		return w.publishFileGeneration(ctx, j)
	} else if err != nil {
		return 0, err
	}
	marker, err := sendingTimedFileGeneration(root)
	if err != nil {
		return 0, err
	}
	current := FileCheckpoint{Generation: marker.Checkpoint.Number, Files: marker.Checkpoint.Files}
	if j.CheckpointMigration {
		// The compatibility view is writable, but the staged generation
		// remains unchanged until the queue accepts this exact migration.
		if _, err := os.Stat(filepath.Join(root, checkpointAck)); errors.Is(err, os.ErrNotExist) {
			if err := w.sendDirectCheckpoint(ctx, j, w.fileCheckpointPublication(j, current, true)); err != nil {
				return 0, err
			}
		} else if err != nil {
			return 0, err
		}
	}
	previousLegacy := current.Generation
	if marker.Checkpoint.LegacyNumber != nil {
		previousLegacy = *marker.Checkpoint.LegacyNumber
	}
	var newest int64
	if j.LegacyCheckpointLayout == "local_first" {
		newest, err = localFirstProgress(view)
	} else {
		newest, err = checkpointProgress(view)
	}
	if err != nil {
		return 0, err
	}
	if newest > previousLegacy || newest == 0 && previousLegacy == 0 {
		legacy, err := jobfiles.ReadLegacy(ctx, view, j.LegacyCheckpointLayout, false)
		if err != nil {
			return 0, err
		}
		save := FileCheckpoint{Generation: legacy.Number, Files: legacy.Files}
		if save.Generation >= previousLegacy && !jobfiles.SameLegacyPayload(legacy, marker.Checkpoint.Generation) {
			if current.Generation == math.MaxInt64 {
				return 0, errInvalidCheckpointGeneration
			}
			next := max(1, save.Generation, current.Generation+1)
			release, err := w.diskBudget.reserve(ctx, root, manifestDiskBytes(save.Files), 0)
			if err != nil {
				return 0, err
			}
			_, err = jobfiles.ConvertLegacyAt(ctx, view, root, j.LegacyCheckpointLayout, legacy, next)
			release()
			if err != nil {
				return 0, err
			}
			w.storageObserver.sample()
		}
	}
	published, err := w.publishFileGeneration(ctx, j)
	if err != nil || published <= 0 || j.LegacyCheckpointLayout != "local_first" {
		return published, err
	}
	save, err := readFileGeneration(root)
	if err != nil {
		return 0, err
	}
	markerPath := filepath.Join(generationDirectory(published), legacyCheckpointFiles, generationMarker)
	legacy := FileCheckpoint{Generation: published, Files: FileManifest{generationMarker: save.Files[markerPath]}}
	return published, writeCheckpointAck(view, localFirstProtocol, legacy)
}

// The legacy working files stay unchanged below the normal generation
// directory. The manifest records the digest of each byte-for-byte copy.
func stageConvertedGeneration(ctx context.Context, dir, captured string, save FileCheckpoint, n int64, layout string) error {
	generation := generationDirectory(n)
	parent := filepath.Join(dir, generation)
	destination := filepath.Join(parent, legacyCheckpointFiles)
	if err := os.MkdirAll(parent, 0700); err != nil {
		return err
	}
	if _, err := os.Lstat(destination); errors.Is(err, os.ErrNotExist) {
		if err := renameStoragePath(ctx, captured, destination); err != nil {
			return err
		}
	} else if err != nil {
		return err
	} else {
		// A previous writer can have installed the directory before syncing
		// the marker. Reuse it only for a byte-identical generation.
		for name, ref := range save.Files {
			if err := verifyFile(ctx, filepath.Join(destination, name), ref); err != nil {
				return err
			}
		}
	}
	files := make(FileManifest, len(save.Files))
	for name, ref := range save.Files {
		files[filepath.Join(generation, legacyCheckpointFiles, name)] = ref
	}
	marker := jobfiles.Marker{Protocol: localFilesProtocol}
	marker.Checkpoint.Generation = jobFileGeneration(FileCheckpoint{Generation: n, Files: files})
	marker.Checkpoint.LegacyNumber = &save.Generation
	marker.Checkpoint.LegacyLayout = layout
	if err := syncModelDirectoryContext(ctx, parent); err != nil {
		return err
	}
	return saveWorkerJSON(dir, generationMarker, marker)
}
