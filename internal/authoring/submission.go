package authoring

import (
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"mycelium/internal/jobfiles"
	"mycelium/internal/myce"
)

type SubmissionOverrides struct {
	Class, Deadline, Platform, Supersedes *string
	Foreground                            bool
}

// SubmissionRefusal maps a local validation failure to the submission exit contract.
type SubmissionRefusal struct {
	code    int
	message string
}

func (e *SubmissionRefusal) Error() string { return e.message }
func (e *SubmissionRefusal) ExitCode() int { return e.code }

func submissionError(code int, message string) error {
	return &SubmissionRefusal{code, message}
}

// SubmissionPlan carries authored intent and the references used to freeze it.
type SubmissionPlan struct {
	Entry  SelectedEntry
	Intent string

	root                                        string
	args                                        []string
	itemInputs                                  map[string]string
	itemRefs, inputRefs, commonRefs, sharedRefs myce.FileManifest
	sourceIdentity                              string
}

// PlanSubmission identifies the parts of an intent that must be compared even
// when a previous preparation already holds a frozen snapshot.
func PlanSubmission(ctx context.Context, root string, p SelectedEntry, data []byte, args []string, itemInputs map[string]string, override SubmissionOverrides, notices io.Writer) (SubmissionPlan, error) {
	if override.Supersedes != nil {
		p.Supersedes = *override.Supersedes
	}
	if override.Class != nil {
		if *override.Class == "" {
			return SubmissionPlan{}, submissionError(64, "class must not be empty")
		}
		p.Class = *override.Class
		if p.Priority != "" {
			// Match submit's legacy normalization: built-in classes use their
			// matching priority; custom classes have no legacy priority.
			switch p.Class {
			case "production", "deadline", "experiment":
				p.Priority = p.Class
			default:
				p.Priority = ""
			}
		}
	}
	if override.Deadline != nil {
		d, err := time.Parse(time.RFC3339, *override.Deadline)
		if err != nil {
			return SubmissionPlan{}, submissionError(64, "deadline must be RFC3339")
		}
		p.Deadline = &d
	}
	if p.Native == nil && len(p.Targets) == 0 && !myce.WantsCommandDiscovery(p.Spec) && IsProduction(p.Spec) {
		return SubmissionPlan{}, submissionError(64, "entry_invalid: "+ProductionTargetsRequired)
	}
	for _, advice := range p.PlacementAdvisories() {
		fmt.Fprintln(notices, "placement advisory: "+advice)
	}
	var err error
	itemRefs := myce.FileManifest{}
	for dest, local := range itemInputs {
		authored := local
		if !jobfiles.SourceInputName(dest) || local == "" {
			return SubmissionPlan{}, submissionError(64, "entry_input_invalid: invalid per-submission input")
		}
		if _, exists := p.Inputs[dest]; exists {
			return SubmissionPlan{}, submissionError(64, "entry_input_invalid: destination overlaps an entry input")
		}
		if !filepath.IsAbs(local) {
			local = filepath.Join(root, local)
		}
		itemRefs[dest], err = identifySubmissionFile(ctx, local)
		if err != nil {
			return SubmissionPlan{}, submissionError(64, "entry_input_invalid: "+myce.PathReadError("inputs."+dest, "submitter", authored, "project-root", "", err).Error())
		}
	}
	// An entry declares its inputs as local file mappings; they lower to the
	// existing immutable files manifest. Outputs retain their ordinary job names.
	// The "Profile" field name is part of every existing default key; keep it.
	intent := Digest(struct {
		Profile string
		Args    []string
	}{string(data), args})
	if override.Class != nil || override.Deadline != nil {
		intent = Digest(struct {
			Intent, Class string
			Deadline      *time.Time
		}{intent, p.Class, p.Deadline})
	}
	if p.Supersedes != "" {
		intent = Digest([]string{intent, p.Supersedes})
	}
	// Uploaded lock bytes are intent: an in-place edit is a new submission, and
	// reusing an explicit key with changed bytes conflicts.
	if err = AttachEnvironmentLock(&p.Spec, root); err != nil {
		return SubmissionPlan{}, submissionError(64, "entry_input_invalid: "+err.Error())
	}
	if len(p.Environment.Files) > 0 {
		intent = Digest(struct {
			Intent      string
			Environment map[string][]byte
		}{intent, p.Environment.Files})
	}
	if len(itemRefs) > 0 {
		// Local filenames are not identity: identical bytes at another path adopt.
		intent = Digest(struct {
			Intent string
			Inputs myce.FileManifest
		}{intent, itemRefs})
	}

	p.Inputs = maps.Clone(p.Inputs)
	p.SharedInputs = maps.Clone(p.SharedInputs)
	return SubmissionPlan{Entry: p, Intent: intent, root: root, args: args, itemInputs: itemInputs, itemRefs: itemRefs}, nil
}

// Identify snapshots source and input identities and derives the default key.
func (plan *SubmissionPlan) Identify(ctx context.Context, key string) (string, error) {
	p, root, itemInputs, itemRefs := &plan.Entry, plan.root, plan.itemInputs, plan.itemRefs
	var err error
	inputRefs := myce.FileManifest{}
	commonRefs := myce.FileManifest{}
	sharedRefs := myce.FileManifest{}
	p.Source, plan.sourceIdentity, err = jobfiles.IdentifySource(ctx, root, p.Source)
	if err != nil {
		return "", submissionError(64, "entry_source_invalid: source unavailable or dirty HEAD; commit it or declare allow_dirty")
	}
	for dest, local := range p.Inputs {
		authored := local
		if !jobfiles.SourceInputName(dest) {
			return "", submissionError(64, "entry_invalid: invalid input name")
		}
		if !filepath.IsAbs(local) {
			local = filepath.Join(root, local)
		}
		inputRefs[dest], err = identifySubmissionFile(ctx, local)
		if err != nil {
			return "", submissionError(64, "entry_input_invalid: "+myce.PathReadError("inputs."+dest, "submitter", authored, "project-root", "", err).Error())
		}
	}
	for dest, ref := range inputRefs {
		// Per-piece bytes differ by piece; keep learned-memory identity common.
		if !strings.HasPrefix(dest, myce.PlainPiecePrefix) {
			commonRefs[dest] = ref
		}
	}
	if p.Inputs == nil {
		p.Inputs = map[string]string{}
	}
	for dest, local := range itemInputs {
		p.Inputs[dest] = local
		inputRefs[dest] = itemRefs[dest]
	}
	for name := range inputRefs {
		for parent := filepath.Dir(name); parent != "."; parent = filepath.Dir(parent) {
			if _, exists := inputRefs[parent]; exists {
				return "", submissionError(64, "entry_input_invalid: input destinations overlap")
			}
		}
	}
	for name, input := range p.SharedInputs {
		if input.Local != "" {
			if input.NAS != "" || len(input.Manifest) > 0 {
				return "", submissionError(64, "entry_input_invalid: local shared input cannot also use NAS")
			}
			local := input.Local
			if !filepath.IsAbs(local) {
				local = filepath.Join(root, local)
			}
			ref, e := identifySubmissionFile(ctx, local)
			if e != nil {
				return "", submissionError(64, "entry_input_invalid: cannot identify shared input")
			}
			if input.SHA256 != "" && input.SHA256 != ref.SHA256 {
				return "", submissionError(64, "entry_input_invalid: shared input "+name+": sha256 differs")
			}
			if input.SizeBytes != 0 && input.SizeBytes != ref.SizeBytes {
				return "", submissionError(64, "entry_input_invalid: shared input "+name+": size differs")
			}
			input.SHA256, input.SizeBytes = ref.SHA256, ref.SizeBytes
			p.SharedInputs[name] = input
			sharedRefs[name] = ref
		}
	}
	if key == "" {
		// The prefix is historical; existing default keys depend on it.
		key = "profile-" + Digest(struct {
			Intent, Source string
			Inputs         myce.FileManifest
		}{plan.Intent, plan.sourceIdentity, inputRefs})
		if len(p.SharedInputs) > 0 {
			key = "profile-" + Digest(struct {
				Base   string
				Shared map[string]myce.SharedInput
			}{key, p.SharedInputs})
		}
	}
	plan.inputRefs, plan.commonRefs, plan.sharedRefs = inputRefs, commonRefs, sharedRefs
	return key, nil
}

type FrozenSubmission struct {
	Spec      myce.Spec
	Uploads   map[string]string
	Extension *myce.Extension
}

// Freeze writes verified upload bytes into a private staging directory owned by
// the caller. The caller publishes the directory together with its receipt.
func (plan SubmissionPlan) Freeze(ctx context.Context, stage, key string) (FrozenSubmission, error) {
	p, root, args := plan.Entry, plan.root, plan.args
	source := filepath.Join(stage, "source.tar")
	ref, err := jobfiles.FreezeSource(ctx, root, p.Source, source)
	if err != nil {
		return FrozenSubmission{}, submissionError(64, "entry_source_invalid: cannot snapshot declared source")
	}
	_, afterIdentity, err := jobfiles.IdentifySource(ctx, root, p.Source)
	if err != nil || afterIdentity != plan.sourceIdentity {
		return FrozenSubmission{}, submissionError(65, "entry_source_changed: source changed while freezing")
	}
	s := p.Spec
	s.SharedInputs = maps.Clone(s.SharedInputs)
	s.AuthoringOrigin = myce.OriginAdapter
	s.RequireTarget = p.Native == nil
	s.Files = myce.FileManifest{".myce-source.tar": myce.FileRef(ref)}
	// Every frozen entry prepares source and input overlays on the worker
	// before prelaunch. Existing receipts retain their frozen wire spec.
	uploads := map[string]string{"files/.myce-source.tar": "source.tar"}
	for dest, local := range p.Inputs {
		if !jobfiles.PortablePath(dest) || dest == ".myce-source.tar" {
			return FrozenSubmission{}, submissionError(64, "entry_invalid: invalid input name")
		}
		if !filepath.IsAbs(local) {
			local = filepath.Join(root, local)
		}
		inputRef := plan.inputRefs[dest]
		frozen := filepath.Join(stage, "input-"+Digest(dest))
		if err = freezeSubmissionFile(ctx, local, frozen, inputRef, "input"); err != nil {
			return FrozenSubmission{}, err
		}
		uploads["files/"+dest] = filepath.Base(frozen)
		s.Files[dest] = inputRef
	}
	for name, input := range p.SharedInputs {
		if input.Local == "" {
			continue
		}
		local := input.Local
		if !filepath.IsAbs(local) {
			local = filepath.Join(root, local)
		}
		frozen := filepath.Join(stage, "shared-"+Digest(name))
		if err = freezeSubmissionFile(ctx, local, frozen, plan.sharedRefs[name], "shared input"); err != nil {
			return FrozenSubmission{}, err
		}
		input.Local = ""
		s.SharedInputs[name] = input
		uploads["shared/"+name] = filepath.Base(frozen)
	}
	if p.Native != nil {
		e, err := FreezeExtension(*p.Native, source)
		if err != nil {
			return FrozenSubmission{}, submissionError(64, "adapter_invalid: "+err.Error())
		}
		p.Native = &e
		s.Extension, s.ExtensionDigest = e.Name+"@"+e.Version, e.Digest
	}
	s.ProfileMemory = Digest(struct {
		Run    myce.RunSpec
		Check  []string
		Inputs myce.FileManifest
		Class  string
	}{p.Run, p.Check, plan.commonRefs, p.MemoryClass})
	// Shared read-only data is common to every item. Keep its identity separate
	// from private destinations and include it in measured memory comparability.
	if len(s.SharedInputs) > 0 {
		s.ProfileMemory = Digest(struct {
			Base   string
			Shared map[string]myce.SharedInput
		}{s.ProfileMemory, s.SharedInputs})
	}
	if p.Execution != nil {
		s.ProfileMemory = Digest(struct {
			Base      string
			Execution *myce.ExecutionSpec
		}{s.ProfileMemory, p.Execution})
	}
	if p.MemoryClass == "per_item" {
		s.ProfileMemory = Digest(struct {
			Base   string
			Args   []string
			Inputs myce.FileManifest
		}{s.ProfileMemory, args, plan.itemRefs})
	}
	s.Inputs = nil
	// Reuse native staging: extract once, then replace source paths with
	// explicit inputs before linkage checks and before any member launches.
	s.PrepareSource = true
	if p.Native != nil {
		s.ProfileMemory = ""
		s.Args = append(slices.Clone(s.Args), args...)
		s.Run = myce.RunSpec{}
	} else if s.Execution != nil {
		execution := *s.Execution
		execution.Main.Command = CheckedCommand(append(slices.Clone(execution.Main.Command), args...), p.Check)
		s.Execution = &execution
	} else {
		s.Run.Command = CheckedCommand(append(slices.Clone(p.Run.Command), args...), p.Check)
	}

	s.SubmissionKey = key
	if err := myce.ValidateTargetPortability(s); err != nil {
		return FrozenSubmission{}, submissionError(64, "entry_invalid: "+err.Error())
	}
	if err = s.Validate(); err != nil {
		return FrozenSubmission{}, submissionError(64, "entry_invalid: "+err.Error())
	}
	return FrozenSubmission{Spec: s, Uploads: uploads, Extension: p.Native}, nil
}

func identifySubmissionFile(ctx context.Context, path string) (myce.FileRef, error) {
	ref, err := jobfiles.IdentifyPath(ctx, path)
	return myce.FileRef(ref), err
}

func freezeSubmissionFile(ctx context.Context, path, dest string, ref myce.FileRef, label string) error {
	if err := jobfiles.FreezePath(ctx, path, dest, jobfiles.Ref(ref)); err != nil {
		if errors.Is(err, jobfiles.ErrIntegrity) {
			return submissionError(65, "entry_input_changed: "+label+" changed while freezing")
		}
		return err
	}
	return nil
}

// AttachEnvironmentLock uploads a relative inline lock and its companions,
// read from the project root like inputs. Absolute paths stay queue-side reads.
func AttachEnvironmentLock(s *myce.Spec, root string) error {
	e := &s.Environment
	if e.LockFile == "" || filepath.IsAbs(e.LockFile) || e.Files != nil {
		return nil
	}
	files, err := myce.ReadEnvironmentLock(e.Backend, e.LockFile, filepath.Join(root, e.LockFile), e.LockFile, "submitter", "project-root")
	if err != nil {
		return err
	}
	e.Files = files
	return nil
}
