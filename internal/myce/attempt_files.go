package myce

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"sync"

	"mycelium/internal/jobfiles"
)

// Existing shared storage is the transport in slice 1. Only relative names go
// over the API. Each hypha supplies its own local mount with --job-file-root.
func confinedPath(root, relative string) (string, error) {
	if root == "" || !safeRelative(relative) {
		return "", errors.New("job files require a root and clean relative names")
	}
	base, err := filepath.EvalSymlinks(root)
	if err != nil {
		return "", err
	}
	base, err = filepath.Abs(base)
	if err != nil {
		return "", err
	}
	p, err := filepath.EvalSymlinks(filepath.Join(base, relative))
	if err != nil {
		return "", err
	}
	rel, err := filepath.Rel(base, p)
	if err != nil || !safeRelative(rel) {
		return "", errors.New("job file escapes shared root")
	}
	return p, nil
}
func (w Worker) prepareExtensionFilesContext(ctx context.Context, j *Job, stateDir string) (stageErr error) {
	ctx = w.storageIOContext(ctx)
	defer func() { observeStorageContext(ctx, stageErr) }()
	operation, input, ref := "prepare", "", (FileRef{})
	defer func() { stageErr = withStagingCause(input, ref, operation, stageErr) }()
	if err := ctx.Err(); err != nil {
		return err
	}
	if len(jobInputPaths(j)) > 0 && w.JobFileRoot == "" {
		return errors.New("job files require a root and clean relative names")
	}
	dir := attemptStorageRoot(*j, stateDir)
	if info, err := os.Lstat(dir); err == nil {
		if !info.IsDir() {
			return errors.New("attempt input folder is not a directory")
		}
		j.Spec.Run.Workdir = dir
		return nil // Atomic publication makes retries idempotent.
	} else if !os.IsNotExist(err) {
		return err
	}
	var staged string
	var err error
	// Worker retention may remove an empty job folder between these calls once.
	for range 2 {
		if err = os.MkdirAll(filepath.Dir(dir), 0700); err != nil {
			return err
		}
		if staged, err = os.MkdirTemp(filepath.Dir(dir), jobfiles.InputStagePattern(j.Attempt)); !errors.Is(err, os.ErrNotExist) {
			break
		}
	}
	if err != nil {
		return err
	}
	defer RemoveOwnedTree(staged)
	inputRoot := staged
	operation = "extension_write"
	if j.Spec.SourceBundle != nil {
		// A translated registration's source (extension_legacy.go).
		if len(j.SourceFiles) == 0 {
			return errors.New("frozen native extension source missing")
		}
		for name, data := range j.SourceFiles {
			if err := sharedInputProgress(ctx); err != nil {
				return err
			}
			if !safeRelative(name) {
				return errors.New("invalid frozen extension path")
			}
			path := filepath.Join(staged, ".myce-extension", name)
			if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
				return err
			}
			if err := os.WriteFile(path, data, 0600); err != nil {
				return err
			}
		}
	}
	if j.Spec.PrepareSource {
		ref, ok := jobInputFiles(j)[".myce-source.tar"]
		if !ok {
			return errors.New("missing frozen source archive")
		}
		input = ".myce-source.tar"
		err = w.copyAttemptInput(ctx, *j, ref, filepath.Join(staged, ".myce-source.tar"))
		if err != nil {
			return withStagingCause(input, ref, "copy", err)
		}
		if err = extractJobSourceContext(ctx, filepath.Join(staged, ".myce-source.tar"), staged); err != nil {
			return withStagingCause(input, ref, "source_extract", err)
		}
	}
	for name, file := range jobInputFiles(j) {
		input, ref, operation = name, file, "source_replace"
		if err := sharedInputProgress(ctx); err != nil {
			return err
		}
		if j.Spec.PrepareSource && name == ".myce-source.tar" {
			continue
		}
		if j.Spec.PrepareSource {
			// Explicit inputs replace source files only after archive extraction.
			if err := removeSourceInput(staged, name); err != nil {
				return err
			}
		}
		err := w.copyAttemptInput(ctx, *j, ref, filepath.Join(inputRoot, name))
		if err != nil {
			return err
		}
	}
	input, ref, operation = "", FileRef{}, "nas_read"
	nasDone := stagingMeasure(ctx, stageNasInputs)
	nasErr := stageJobFilesContext(ctx, jobInputPaths(j), func(name, source string) error {
		p, err := sharedInputPath(ctx, w.JobFileRoot, source)
		if err != nil {
			return withStagingCause(name, FileRef{}, "nas_read", err)
		}
		return withStagingCause(name, FileRef{}, "copy", copyNASInput(ctx, w.Client, p, filepath.Join(staged, name), nil, nil))
	})
	nasDone(nasErr)
	if nasErr != nil {
		return nasErr
	}
	input, ref = "", FileRef{}
	publishDone := stagingMeasure(ctx, stageWorkPublish)
	defer func() { publishDone(stageErr) }()
	operation = "sync"
	if err := syncModelDirectoryContext(ctx, staged); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	operation = "publish"
	if err := renameStoragePath(ctx, staged, dir); err != nil {
		return err
	}

	if err := syncWorkerDir(filepath.Dir(dir)); err != nil {
		return err
	}
	j.Spec.Run.Workdir = dir
	return nil
}

func stageJobFilesContext(ctx context.Context, files map[string]string, stage func(name, source string) error) error {
	// Two copies overlap the independent NAS reads/writes seen in dependent jobs,
	// while bounding added load on shared storage. Join every active copy
	// before the caller can publish the snapshot or clean failed scratch.
	slots := make(chan struct{}, 2)
	var pending sync.WaitGroup
	var mu sync.Mutex
	var result error
	for name, source := range files {
		select {
		case slots <- struct{}{}:
		case <-ctx.Done():
			pending.Wait()
			return errors.Join(result, ctx.Err())
		}
		mu.Lock()
		failed := result != nil || ctx.Err() != nil
		mu.Unlock()
		if failed {
			<-slots
			break
		}
		pending.Go(func() {
			defer func() { <-slots }()
			if err := stage(name, source); err != nil {
				mu.Lock()
				result = errors.Join(result, err)
				mu.Unlock()
			}
		})
	}
	pending.Wait()
	return errors.Join(result, ctx.Err())
}

func outputRelative(j Job, name, prefix string) string {
	return filepath.Join(prefix, j.ID, strconv.Itoa(j.Attempt), name)
}
func (j Job) publishesNASOutputs() bool {
	return !j.storedFileResults() && (j.Spec.hasVariants() || j.Spec.After != nil) && len(j.Spec.Outputs) > 0
}

func (w Worker) publishExtensionFiles(j Job, attemptWork, stateDir string) (err error) {
	step := "output_publication"
	defer func() { err = finalizationErrorFor(step, "", err) }()
	if !j.publishesNASOutputs() {
		return nil
	}
	if w.JobFileRoot == "" {
		return errors.New("job files require a root and clean relative names")
	}
	return w.publishJobFileExtension(context.Background(), j, stateDir)
}
