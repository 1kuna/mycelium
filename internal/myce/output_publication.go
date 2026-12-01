package myce

import (
	"context"
	"path/filepath"
)

func (w Worker) publishOutputFiles(ctx context.Context, j Job, parent string, step, outputName *string) (FileManifest, bool, error) {
	return publishJobResults(ctx, w, j, parent, filepath.Join(attemptPublicationRoot(j, parent), "outputs"), step, outputName)
}
