package myce

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"mycelium/internal/bytestore"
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
		if !bytestore.PortablePath(name) || name == RunOutputManifest {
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

// PreparedRun carries the validated inline command and its optional output manifest.
type PreparedRun struct {
	Spec     Spec
	manifest string
	cleanup  func()
}

func PrepareInlineRun(spec Spec, gpu, deadline string, hostMemory float64, outputs []string) (PreparedRun, error) {
	platform := "cpu"
	if gpu != "" {
		if !PhysicalAcceleratorPlatform(gpu) {
			return PreparedRun{}, errors.New("gpu must be cuda, xpu or metal")
		}
		platform, spec.Needs.HostMemoryGB = gpu, hostMemory
	}
	if len(spec.Run.Command) == 0 {
		return PreparedRun{}, errors.New("run requires a command")
	}
	if spec.Name == "" {
		spec.Name = filepath.Base(spec.Run.Command[0])
	}
	if spec.SubmissionKey == "" {
		spec.SubmissionKey = "run-" + rand.Text()
	}
	spec.AuthoringOrigin = OriginCommand
	spec.Needs.Platform = Platform{Required: []string{platform}}
	run := PreparedRun{Spec: spec}
	if len(outputs) > 0 {
		var err error
		run.manifest, run.cleanup, err = AttachRunOutputs(&run.Spec, outputs)
		if err != nil {
			return PreparedRun{}, err
		}
	}
	if deadline != "" {
		parsed, err := time.Parse(time.RFC3339, deadline)
		if err != nil {
			run.Close()
			return PreparedRun{}, errors.New("deadline must be RFC3339")
		}
		run.Spec.Deadline = &parsed
	}
	if err := run.Spec.Validate(); err != nil {
		run.Close()
		return PreparedRun{}, err
	}
	return run, nil
}

func (r PreparedRun) Close() {
	if r.cleanup != nil {
		r.cleanup()
	}
}

var ErrInlineSubmitInterrupted = errors.New("inline submit interrupted before its reply")

func (r PreparedRun) Submit(ctx context.Context, c Client) (*Job, error) {
	s := r.Spec
	if r.manifest != "" {
		if err := c.uploadPath(WithFileStoreSubmission(ctx, s), r.manifest, s.Files[RunOutputManifest], jobInputUploadPurpose); err != nil {
			if ctx.Err() != nil {
				return nil, errors.New("run interrupted before submission; nothing submitted")
			}
			return nil, fmt.Errorf("output manifest upload failed: %w", err)
		}
	}
	job, err := c.Submit(ctx, s)
	if err != nil && ctx.Err() != nil {
		return nil, ErrInlineSubmitInterrupted
	}
	if err != nil {
		return nil, fmt.Errorf("submit failed (project %s, submission key %s): %w", s.Project, s.SubmissionKey, err)
	}
	return job, nil
}
