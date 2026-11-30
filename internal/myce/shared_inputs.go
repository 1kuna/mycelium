package myce

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"strings"
)

// SharedInput names reproducible read-only data, independent of an attempt.
// NAS names are relative to the worker's checkpoint root. Local is profile-only.
type SharedInput struct {
	NAS           string       `json:"nas,omitempty" yaml:"nas,omitempty"`
	Local         string       `json:"-" yaml:"local,omitempty"`
	SHA256        string       `json:"sha256,omitempty" yaml:"sha256,omitempty"`
	SizeBytes     int64        `json:"size_bytes,omitempty" yaml:"size_bytes,omitempty"`
	Archive       string       `json:"archive,omitempty" yaml:"archive,omitempty"`
	UnpackedBytes int64        `json:"unpacked_bytes,omitempty" yaml:"unpacked_bytes,omitempty"`
	ManifestFile  string       `json:"manifest_file,omitempty" yaml:"manifest_file,omitempty"`
	Manifest      FileManifest `json:"manifest,omitempty" yaml:"manifest,omitempty"`
	// Worker-only resolved model sources. These are not authored paths or wire
	// identity: the manifest still verifies every copied/cloned destination.
	sources map[string]string
	model   *ModelSnapshot
	// Model hub snapshots: fetch writes a manifest file that has no local
	// source, verified against its ref; the entry is re-fetchable when evicted.
	hub   bool
	fetch func(ctx context.Context, name, target string, ref FileRef) error
}

// SharedInputEvidence counts successful cache acquisitions during this worker
// process. NASDeclaredBytes sums declared source sizes for completed cold NAS stages; it is not network traffic.
type SharedInputEvidence struct {
	Hits             uint64 `json:"hits"`
	Misses           uint64 `json:"misses"`
	NASDeclaredBytes uint64 `json:"nas_declared_bytes"`
}

func (s SharedInput) ref() FileRef { return FileRef{s.SHA256, s.SizeBytes} }
func (s SharedInput) key() string {
	// Source locations are not identity: identical bytes share across NAS aliases.
	return identityHash(struct {
		Ref      FileRef
		Archive  string
		Tree     bool
		Manifest FileManifest
	}{s.ref(), s.Archive, s.ManifestFile != "", s.Manifest})
}
func (s SharedInput) bytes() int64 {
	if len(s.Manifest) > 0 {
		var n int64
		for _, f := range s.Manifest {
			n += f.SizeBytes
		}
		return n
	}
	if s.Archive != "" || s.ManifestFile != "" {
		return s.UnpackedBytes
	}
	return s.SizeBytes
}
func (s SharedInput) validate() error {
	if s.Local != "" || s.NAS != "" && !safeRelative(s.NAS) {
		return errors.New("shared input requires a NAS-relative path or stored hash")
	}
	if s.ManifestFile != "" {
		if s.NAS == "" || !safeRelative(s.ManifestFile) || len(s.Manifest) > 0 || s.Archive != "" || s.UnpackedBytes <= 0 {
			return errors.New("manifest_file requires NAS-relative tree and manifest paths, a manifest identity and unpacked_bytes")
		}
		return s.ref().validate()
	}
	if len(s.Manifest) > 0 {
		if s.NAS == "" || s.Archive != "" || s.SHA256 != "" || s.SizeBytes != 0 || s.UnpackedBytes != 0 {
			return errors.New("tree manifest requires only a NAS path and file manifest")
		}
		if err := s.Manifest.validate(); err != nil {
			return err
		}
	} else {
		if err := s.ref().validate(); err != nil {
			return err
		}
		if s.Archive != "" && s.Archive != "tar" && s.Archive != "tar.gz" {
			return errors.New("shared archive must be tar or tar.gz")
		}
		if s.Archive != "" && s.UnpackedBytes <= 0 || s.Archive == "" && s.UnpackedBytes != 0 {
			return errors.New("shared archive requires positive unpacked_bytes")
		}
	}
	if s.bytes() < 0 {
		return errors.New("shared input size overflow")
	}
	return nil
}
func sharedStoredFiles(s Spec) FileManifest {
	files := FileManifest{}
	for n, input := range s.SharedInputs {
		if input.NAS == "" {
			files["shared/"+n] = input.ref()
		}
	}
	return files
}
func submissionFiles(s Spec) FileManifest {
	files := sharedStoredFiles(s)
	for n, ref := range s.Files {
		files["files/"+n] = ref
	}
	return files
}
func validateSharedInputs(s Spec) error {
	if len(s.SharedInputs) == 0 {
		return nil
	}
	if s.Run.Workdir != "" {
		return errors.New("shared inputs require plain native commands in an isolated work folder")
	}
	for n, input := range s.SharedInputs {
		if n == "" || strings.Trim(n, "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789_") != "" {
			return errors.New("shared input names must use letters, digits and underscores")
		}
		for other := range s.SharedInputs {
			if other != n && strings.EqualFold(n, other) {
				return errors.New("shared input environment names collide")
			}
		}
		if err := input.validate(); err != nil {
			return fmt.Errorf("shared input %s: %w", n, err)
		}
	}
	return nil
}
func (w Worker) acquireSharedInputs(ctx context.Context, j Job) (map[string]string, func(), error) {
	ctx = w.storageIOContext(ctx)
	var env map[string]string
	var inputRelease func()
	var err error
	if j.Spec.ephemeral() {
		env, err = w.acquireEphemeralInputs(ctx, j)
		inputRelease = func() {}
	} else {
		env, inputRelease, err = w.acquireCachedSharedInputs(ctx, j)
	}
	if err != nil {
		return nil, nil, err
	}
	// Model preparation receives only the software declaration. The worker
	// grants the exact acquired data paths read-only under CI isolation.
	models, releases, err := w.acquireModelSnapshots(ctx, j)
	if err != nil {
		inputRelease()
		return nil, nil, err
	}
	maps.Copy(env, models)
	return env, func() {
		for i := len(releases) - 1; i >= 0; i-- {
			releases[i]()
		}
		inputRelease()
	}, nil
}

func (w Worker) acquireCachedSharedInputs(ctx context.Context, j Job) (map[string]string, func(), error) {
	env := map[string]string{}
	releases := []func(){}
	release := func() {
		for i := len(releases) - 1; i >= 0; i-- {
			releases[i]()
		}
	}
	for n, input := range j.Spec.SharedInputs {
		if w.sharedInputs == nil {
			release()
			return nil, nil, errors.New("shared input cache unavailable")
		}
		path, done, err := w.sharedInputs.Acquire(ctx, input, w.CheckpointRoot)
		if err != nil {
			release()
			if d := pathDiagnostic(err); d != nil && d.Field == "shared_inputs" {
				d.Field = "shared_inputs." + n + ".nas"
				err = &pathReadError{diagnostic: *d, cause: err}
			}
			return nil, nil, withStagingCause("shared_inputs/"+n, FileRef{SHA256: input.SHA256, SizeBytes: input.SizeBytes}, "shared_input", err)
		}
		releases = append(releases, done)
		env["MYCE_INPUT_"+strings.ToUpper(n)] = path
	}
	return env, release, nil
}

// StoredInputFiles returns the queue-backed input references for upload/preflight.
func (s Spec) StoredInputFiles() FileManifest { return submissionFiles(s) }

func sharedInputsFit(s Spec, m *Machine) bool {
	if len(s.ModelSnapshots) > 0 {
		if m == nil || !contains(m.Capabilities, modelSnapshotsCapability) || s.Resumable && !contains(m.Capabilities, modelSnapshotResumeCapability) {
			return false
		}
		// Assignment redelivery also checks staging capabilities.
		if s.ephemeral() && ephemeralWorkerRefusal(s, m) != "" {
			return false
		}
	}
	return len(s.SharedInputs) == 0 || m != nil && contains(m.Capabilities, "shared_inputs_v1") && (!s.extensionJob() || contains(m.Capabilities, "extension_shared_inputs_v1"))
}
