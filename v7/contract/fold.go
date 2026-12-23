package contract

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"maps"
	"path"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
	"strings"
)

// Fold moves the authored placement, inputs, priority and advanced sections
// onto the stored fields. A choice made in both forms is refused. Folding
// twice is harmless.
func (s *Spec) Fold() error {
	switch s.Priority {
	case "urgent", "normal", "low":
		if s.JobPriority != "" && s.JobPriority != s.Priority {
			return foldErr("job_priority_invalid", "priority", "priority and job_priority differ; keep only priority")
		}
		s.JobPriority, s.Priority = s.Priority, ""
	}
	if err := s.foldAdvanced(); err != nil {
		return err
	}
	if err := s.foldPlacement(); err != nil {
		return err
	}
	if err := s.foldInputs(); err != nil || s.Pipeline == nil {
		return err
	}
	// A stage job keeps its advanced section until its resident is derived.
	p := *s.Pipeline
	p.Stages = slices.Clone(p.Stages)
	for i := range p.Stages {
		job := &p.Stages[i].Job
		if err := errors.Join(job.foldPlacement(), job.foldInputs()); err != nil {
			return fmt.Errorf("pipeline.stages[%d].job: %w", i, err)
		}
	}
	s.Pipeline = &p
	return nil
}

func (s *Spec) foldAdvanced() error {
	a := s.Advanced
	s.Advanced = nil
	if a == nil {
		return nil
	}
	flat, nested := reflect.ValueOf(s).Elem(), reflect.ValueOf(a).Elem()
	for i := range nested.NumField() {
		f, value := nested.Type().Field(i), nested.Field(i)
		if f.Name == "Exclusive" || value.IsZero() {
			continue
		}
		dest := flat.FieldByName(f.Name)
		if !dest.IsZero() && !reflect.DeepEqual(dest.Interface(), value.Interface()) {
			key, _, _ := strings.Cut(f.Tag.Get("json"), ",")
			return foldErr("job_spec_invalid", key, key+" is set at top level and under advanced with different values; keep only advanced."+key)
		}
		dest.Set(value)
	}
	switch a.Exclusive {
	case "":
	case "device":
		s.ExclusiveDevice = true
	default: // r6.77 refuses exclusive: host as well
		return foldErr("job_spec_invalid", "exclusive", "advanced.exclusive must be device")
	}
	return nil
}

// placementReasons maps the fields a placement reason can explain to the
// requirement_reasons keys the queue has always stored.
var placementReasons = map[string]string{"machines": "host", "exclude_machines": "excluded_machines", "device": "device", "targets": "targets"}

func (s *Spec) foldPlacement() error {
	p := s.Placement
	s.Placement = nil
	if p == nil {
		return nil
	}
	refuse := func(field, message string) error {
		return foldErr("job_placement_invalid", "placement."+field, "placement."+field+" "+message)
	}
	if len(s.AllowedMachines) > 0 && len(p.Machines) > 0 {
		return refuse("machines", "is also set as allowed_machines; keep only placement.machines")
	}
	if len(s.ExcludedMachines) > 0 && len(p.ExcludeMachines) > 0 {
		return refuse("exclude_machines", "is also set as excluded_machines; keep only placement.exclude_machines")
	}
	if len(s.Targets) > 0 && len(p.Targets) > 0 {
		return refuse("targets", "is also set as targets; keep only placement.targets")
	}
	if len(p.Machines) > 0 {
		s.AllowedMachines = p.Machines
	}
	if len(p.ExcludeMachines) > 0 {
		s.ExcludedMachines = p.ExcludeMachines
	}
	if len(p.Targets) > 0 {
		s.Targets = p.Targets
	}
	if p.Device != "" {
		g := GPUSelection{}
		if s.Needs.GPU != nil {
			g = *s.Needs.GPU
		}
		if len(g.Devices) > 0 {
			return refuse("device", "is also set as needs.gpu.devices; keep only placement.device")
		}
		g.Devices = []string{p.Device}
		s.Needs.GPU = &g
	}
	if len(p.Reasons) == 0 {
		return nil
	}
	s.RequirementReasons = maps.Clone(s.RequirementReasons)
	if s.RequirementReasons == nil {
		s.RequirementReasons = map[string]string{}
	}
	for _, field := range slices.Sorted(maps.Keys(p.Reasons)) {
		key, ok := placementReasons[field]
		switch {
		case !ok:
			return refuse("reasons."+field, "names no placement field; use machines, exclude_machines, device or targets")
		case strings.TrimSpace(p.Reasons[field]) == "":
			return refuse("reasons."+field, "must say why")
		case s.RequirementReasons[key] != "":
			return refuse("reasons."+field, "is also set as requirement_reasons."+key+"; keep only the placement reason")
		}
		s.RequirementReasons[key] = p.Reasons[field]
	}
	return nil
}

// foldInputs sorts the inputs map into the files, shared inputs and model
// snapshots the queue stores. Local paths stay for the submitter to upload.
func (s *Spec) foldInputs() error {
	local := map[string]Input{}
	files, shared, models := maps.Clone(s.Files), maps.Clone(s.SharedInputs), maps.Clone(s.ModelSnapshots)
	for _, name := range slices.Sorted(maps.Keys(s.Inputs)) {
		in := s.Inputs[name]
		isModel := in.Repo != "" || in.Revision != "" || len(in.Files) > 0
		file, isFile := in.File()
		_, inFiles := files[name]
		_, inShared := shared[name]
		_, inModels := models[name]
		field := "inputs." + name
		switch {
		case inFiles || inShared || inModels:
			return foldErr("job_inputs_invalid", field, field+" is also set as a stored file, shared input or model snapshot; keep only inputs")
		case in.Path != "":
			local[name] = in
		case isModel && (in.shared() || in.SHA256 != "" || in.SizeBytes != 0):
			return foldErr("job_inputs_invalid", field, field+" mixes a model snapshot (repo, revision, files) with a file")
		case isModel:
			setInput(&models, name, ModelSnapshot{Repo: in.Repo, Revision: in.Revision, Files: in.Files})
		case in.shared():
			stored := in.SharedInput
			stored.Local = in.Local
			setInput(&shared, name, stored)
		case isFile:
			setInput(&files, name, file)
		default:
			return foldErr("job_inputs_invalid", field, field+" takes a local path, an uploaded file {sha256, size_bytes}, shared data {nas: PATH} or {local: PATH}, or a model {repo, revision}")
		}
	}
	s.Files, s.SharedInputs, s.ModelSnapshots, s.Inputs = files, shared, models, nil
	if len(local) > 0 {
		s.Inputs = local
	}
	return nil
}

// shared reports whether anything besides an identity describes the data.
func (in Input) shared() bool {
	source := in.SharedInput
	source.SHA256, source.SizeBytes = "", 0
	return in.Shared || in.Local != "" || !reflect.ValueOf(source).IsZero()
}

// File is the uploaded file this input places in the work folder, if it is one.
func (in Input) File() (FileRef, bool) {
	isFile := in.Path == "" && in.SHA256 != "" && !in.shared() && in.Repo == "" && in.Revision == "" && len(in.Files) == 0
	return FileRef{SHA256: in.SHA256, SizeBytes: in.SizeBytes}, isFile
}

func setInput[M ~map[string]V, V any](m *M, name string, v V) {
	if *m == nil {
		*m = M{}
	}
	(*m)[name] = v
}

// LocalInputs lists the files the submitter must upload, by destination.
func (s Spec) LocalInputs() map[string]string {
	var out map[string]string
	for name, in := range s.Inputs {
		setInput(&out, name, in.Path)
	}
	return out
}

func foldErr(code, field, msg string) error {
	return &APIError{Status: 400, Code: code, Field: field, Message: msg}
}

// NormalizeClass fills the job class identically for placement advice and
// admission. A stored job repeats its class as priority.
func (s *Spec) NormalizeClass() error {
	legacy := []string{"production", "deadline", "experiment"}
	if s.Priority != "" && !slices.Contains(legacy, s.Priority) {
		return foldErr("job_priority_invalid", "priority", "priority takes urgent, normal or low; the kind of work is class")
	}
	if s.Class != "" && s.Priority != "" && s.Class != s.Priority {
		return foldErr("job_class_invalid", "class", "class and priority must agree")
	}
	s.Class = s.EffectiveClass()
	classes := JobClasses()
	if !slices.Contains(classes, s.Class) {
		return foldErr("job_class_invalid", "class", "class must be one of "+strings.Join(classes, ", "))
	}
	if s.Priority == "" && slices.Contains(legacy, s.Class) {
		s.Priority = s.Class
	}
	return nil
}

// ValidateSubmissionPriority handles the optional initial priority. A
// pipeline's task commits let its residents yield between attempts.
func (s Spec) ValidateSubmissionPriority() error {
	if s.JobPriority == "" {
		return nil
	}
	s.Preemptible = s.Preemptible || s.Pipeline != nil
	return s.ValidatePriority(s.JobPriority)
}

// ValidatePriority checks a requested level against the folded job's ability to yield.
func (s *Spec) ValidatePriority(level string) error {
	if !ValidPriority(level) {
		return foldErr("job_priority_invalid", "priority", "use urgent, normal or low")
	}
	if level == "low" && !s.Resumable && !s.Preemptible {
		return foldErr("job_priority_invalid", "priority", "low work must yield immediately: declare tested resumable saves or allow restart from scratch with --preemptible at submission")
	}
	return nil
}

// ValidateReferences checks which jobs can use fresh reference trials and which outputs they cover.
func (s *Spec) ValidateReferences() error {
	var findings []error
	extension := s.Extension != "" || s.ExtensionDigest != ""
	if s.VerifiedOnly && len(s.Reference) == 0 {
		findings = append(findings, foldErr("job_reference_invalid", "verified_only", "supply a reference for the result"))
	}
	if t := s.Trial; t != nil && (!ValidSHA(t.Scope) || !ValidSHA(t.Revision) || len(s.Reference) == 0 || s.VerifiedOnly ||
		len(s.AllowedMachines) != 1 || len(s.Targets) != 1 || s.SubmissionKey == "") {
		findings = append(findings, foldErr("job_reference_invalid", "trial", "use the identity from qualification for a keyed reference trial on one machine and target"))
	}
	if len(s.Reference) != 0 {
		if extension || s.Execution != nil || s.After != nil || s.Pipeline != nil || s.FanOut != nil ||
			len(s.Args) != 0 || len(s.SharedInputs) != 0 || len(s.ModelSnapshots) != 0 || s.Resumable || s.EffectiveClass() == "production" {
			findings = append(findings, foldErr("job_reference_invalid", "reference", "use a single non-production command with frozen file inputs, or an adapter with native qualification and separate production approval"))
		}
		for name, ref := range s.Reference {
			if !ref.Valid() || s.Outputs[name] == "" || !filepath.IsLocal(name) || strings.ContainsAny(name, "*?[") || path.Clean(name) != name {
				findings = append(findings, foldErr("job_reference_invalid", "reference", "each reference must identify one declared output file by SHA-256 and size"))
				break
			}
		}
	}
	return ValidationErrors(findings...)
}

// ValidateRecovery checks whether the job can keep checkpoints under its data policy.
func (s *Spec) ValidateRecovery() error {
	var findings []error
	extension := s.Extension != "" || s.ExtensionDigest != ""
	individual := s.Resumable && !extension && s.FanOut == nil && s.After == nil && s.WorkerData == ""
	if !(individual && s.CheckpointPolicy == "local_files" || !individual && s.CheckpointPolicy == "") {
		findings = append(findings, foldErr(CodeCheckpointPolicy, "checkpoint", "a resumable individual plain command declares advanced.checkpoint: local_files; other jobs declare no checkpoint"))
	}
	switch s.WorkerData {
	case "":
	case WorkerDataEphemeral:
		if s.Resumable {
			findings = append(findings, foldErr("job_worker_data_unsupported", "worker_data", "ephemeral worker data requires non-resumable work"))
		}
	default:
		findings = append(findings, foldErr("job_worker_data_unsupported", "worker_data", "worker_data must be ephemeral"))
	}
	return ValidationErrors(findings...)
}

// ---- Input cache keys -------------------------------------------------------

// The per-machine input cache is keyed by content identity: "files/SHA256"
// for one verified file, "trees/ID" for an unpacked archive, a manifest tree
// or a model snapshot. The worker's stager lays its cache out by these keys
// and reports them in Checkin.Cached; core derives the same keys for queued
// work (JobView.Inputs, CheckinReply.Needed).

// FileKey is the cache key of one verified file.
func FileKey(ref FileRef) string { return "files/" + ref.SHA256 }

// SharedInputKey is the cache key of one shared input.
func SharedInputKey(in SharedInput) string {
	switch {
	case len(in.Manifest) > 0:
		return "trees/" + ManifestID(in.Manifest)
	case in.ManifestFile != "":
		return "trees/" + identity("manifest", in.SHA256)
	case in.Archive != "":
		return "trees/" + identity("archive", in.Archive, in.SHA256)
	}
	return "files/" + in.SHA256
}

// ModelKey is the cache key of one model snapshot: repository, revision and
// the selected files.
func ModelKey(m ModelSnapshot) string {
	selected := slices.Sorted(slices.Values(m.Files))
	return "trees/" + identity(append([]string{"model", m.Repo, m.Revision}, selected...)...)
}

// ManifestID is a tree's content identity: its sorted names and refs.
func ManifestID(m FileManifest) string {
	parts := []string{"tree"}
	for _, name := range slices.Sorted(maps.Keys(m)) {
		parts = append(parts, name+" "+m[name].SHA256+" "+strconv.FormatInt(m[name].SizeBytes, 10))
	}
	return identity(parts...)
}

// InputKeys lists the cache keys of a job's inputs, sorted and unique.
func InputKeys(files FileManifest, shared map[string]SharedInput, models map[string]ModelSnapshot) []string {
	var keys []string
	for _, ref := range files {
		keys = append(keys, FileKey(ref))
	}
	for _, in := range shared {
		keys = append(keys, SharedInputKey(in))
	}
	for _, m := range models {
		keys = append(keys, ModelKey(m))
	}
	slices.Sort(keys)
	return slices.Compact(keys)
}

func identity(parts ...string) string {
	sum := sha256.Sum256([]byte(strings.Join(parts, "\n")))
	return hex.EncodeToString(sum[:])
}
