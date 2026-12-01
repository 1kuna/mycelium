package myce

import (
	"context"
	"errors"
	"os"
	"path/filepath"

	"mycelium/internal/filestore"
)

// StageLocalInputs uploads declared mappings and replaces them with content IDs.
func (c Client) StageLocalInputs(ctx context.Context, spec *Spec, folder string) error {
	if len(spec.Files) > 0 {
		return errors.New("files-from cannot be combined with files")
	}
	resolved, err := filepath.EvalSymlinks(folder)
	if err != nil {
		return err
	}
	resolved, err = filepath.Abs(resolved)
	if err != nil {
		return err
	}
	root, err := os.OpenRoot(resolved)
	if err != nil {
		return err
	}
	defer root.Close()
	ctx = WithFileStoreSubmission(ctx, *spec)
	files := FileManifest{}
	for name, source := range spec.Inputs {
		if filepath.IsAbs(source) {
			return errors.New("input source must be relative")
		}
		resolvedSource, err := filepath.EvalSymlinks(filepath.Join(resolved, source))
		if err != nil {
			return err
		}
		relative, err := filepath.Rel(resolved, resolvedSource)
		if err != nil || !filepath.IsLocal(relative) {
			return errors.New("input escapes files-from folder")
		}
		file, err := filestore.OpenRegular(root, relative)
		if err != nil {
			return err
		}
		ref, err := IdentifyOpenFile(ctx, file)
		if err == nil {
			err = c.UploadJobInputFile(ctx, file, ref)
		}
		closeErr := file.Close()
		if err = errors.Join(err, closeErr); err != nil {
			return err
		}
		files[name] = ref
	}
	spec.Files, spec.Inputs = files, nil
	return nil
}
