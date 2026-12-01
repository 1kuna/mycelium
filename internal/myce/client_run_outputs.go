package myce

import (
	"errors"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"mycelium/internal/filestore"
)

// RunOutputManifest carries inline --output names as the job's one stored
// input. A plain command returns declared outputs through the verified file
// store only when it uses stored files (Spec.Validate refuses plain outputs
// otherwise), so this small manifest is that transport's carrier; it also lists
// the expected files beside the command in its private working folder.
const RunOutputManifest = ".myce-outputs"

var ErrRunOutputPath = errors.New("--output must be a clean relative path")

// AttachRunOutputs declares outputs on an inline spec and writes the manifest
// to a private temporary file for upload. The caller runs cleanup.
func AttachRunOutputs(s *Spec, outputs []string) (string, func(), error) {
	s.Outputs = map[string]string{}
	for _, name := range outputs {
		if !filestore.PortablePath(name) || name == RunOutputManifest {
			return "", nil, ErrRunOutputPath
		}
		s.Outputs[name] = "results"
	}
	dir, err := os.MkdirTemp("", "myce-run-")
	if err != nil {
		return "", nil, err
	}
	cleanup := func() { _ = os.RemoveAll(dir) }
	path := filepath.Join(dir, "outputs")
	names := slices.Sorted(maps.Keys(s.Outputs))
	if err = os.WriteFile(path, []byte(strings.Join(names, "\n")+"\n"), 0600); err != nil {
		cleanup()
		return "", nil, err
	}
	ref, err := IdentifyFile(path)
	if err != nil {
		cleanup()
		return "", nil, err
	}
	s.Files = FileManifest{RunOutputManifest: ref}
	return path, cleanup, nil
}
