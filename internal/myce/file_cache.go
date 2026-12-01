package myce

import (
	"context"
	"errors"
	"strings"
	"sync"
)

// FileCache contains only reproducible store copies. Attempt folders hold private
// copies, so commands cannot mutate shared blobs and cache eviction cannot race use.
type FileCache struct {
	budget    *workerDiskBudget
	Root      string
	Limit     int64
	Clock     Clock
	Client    Client
	automatic bool
	diskProbe func(string) (DiskReading, error)
	mu        sync.Mutex
}

func (c *FileCache) copyTo(ctx context.Context, ref FileRef, dest string) (stageErr error) {
	return stageJobFile(ctx, c, ref, dest)
}

func validateJobFiles(s Spec) error {
	if err := validateSharedInputs(s); err != nil {
		return err
	}
	if err := validateModelSnapshots(s); err != nil {
		return err
	}
	if err := s.Files.validate(); err != nil {
		return err
	}
	if len(s.Files) > 0 && (len(s.Inputs) > 0 || s.Run.Workdir != "") {
		return errors.New("stored files use a private working folder; cannot mix NAS inputs or workdir")
	}
	all := FileManifest{}
	for n, f := range s.Files {
		all[n] = f
	}
	for n, p := range s.Outputs {
		if !validOutputDeclaration(n) || !safeRelative(p) {
			return errors.New("outputs require clean relative names, folders (dir/) or globs, and prefixes")
		}
		if kind, _ := outputKind(n); kind != outputFile {
			if err := validateOutputPatternSpec(s); err != nil {
				return err
			}
			continue
		}
		if _, ok := all[n]; ok {
			return errors.New("input and output names overlap")
		}
		all[n] = FileRef{SHA256: strings.Repeat("0", 64)}
	}
	return all.validate()
}
