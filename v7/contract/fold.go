package contract

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"maps"
	"path"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"
)

// SubmissionLookup identifies an exact pending submission without sending
// the command, environment or any file bytes.
type SubmissionLookup struct {
	Project     string `json:"project"`
	Key         string `json:"submission_key"`
	Fingerprint string `json:"fingerprint"`
}

// SubmissionFingerprint identifies a submission's content: the folded, normalized spec
// without its key and authoring origin. An identical repeat under the same
// key returns the bound job; a different fingerprint is a conflict.
func SubmissionFingerprint(s Spec) string {
	s.SubmissionKey, s.AuthoringOrigin, s.JobPriority = "", "", ""
	s.OnlyPlatform = false // its needs already name the platform, and older tools don't send it
	s.ToolHints = nil      // automatic placement advice does not create new work
	data, _ := json.Marshal(s)
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

// FoldAdvanced moves the advanced section onto the flat fields and
// lowers advanced.pin. A field set in both places with
// different values, a second pin kind, a pin beside a legacy selector of the
// same kind, or a missing pin reason is refused. beside holds requirement reasons a
// read-only request sends next to the spec. Folding twice is harmless.
func (s *Spec) FoldAdvanced(beside map[string]string) error {
	if err := s.foldJobPriority(); err != nil {
		return err
	}
	return s.foldAdvanced(beside, false)
}

// FoldAuthoredAdvanced preserves the authored pin rules and checks worker
// data before preview or submission can read inputs.
func (s *Spec) FoldAuthoredAdvanced() error {
	if err := s.foldJobPriority(); err != nil {
		return err
	}
	return s.foldAuthoredAdvanced()
}

func (s *Spec) foldAuthoredAdvanced() error {
	if err := s.foldAdvanced(nil, true); err != nil {
		return err
	}
	return ValidateWorkerData(s.WorkerData)
}

func (s *Spec) foldJobPriority() error {
	// The command line calls scheduling levels priority. Accept those same
	// values in YAML or JSON before deriving the canonical submission identity.
	if ValidPriority(s.Priority) {
		if s.JobPriority != "" && s.JobPriority != s.Priority {
			return foldErr("job_priority_invalid", "priority", "priority and job_priority name different scheduling levels; set job_priority once")
		}
		s.JobPriority, s.Priority = s.Priority, ""
	}
	return nil
}

func (s *Spec) foldAdvanced(beside map[string]string, authored bool) error {
	a := s.Advanced
	s.Advanced = nil
	if a == nil {
		return nil
	}
	flat, nested := reflect.ValueOf(s).Elem(), reflect.ValueOf(a).Elem()
	for i := range nested.NumField() {
		f, value := nested.Type().Field(i), nested.Field(i)
		if f.Name == "Pin" || f.Name == "Exclusive" || value.IsZero() {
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
	if a.Pin == nil {
		return nil
	}
	p := *a.Pin
	var key, value string
	for _, kv := range [][2]string{{"host", p.Host}, {"device", p.Device}, {"target", p.Target}} {
		if kv[1] == "" {
			continue
		}
		if key != "" {
			key = "several"
			break
		}
		key, value = kv[0], kv[1]
	}
	listed := key == "host" && len(s.AllowedMachines)+len(s.ExcludedMachines) > 0 ||
		key == "device" && s.Needs.GPU != nil && len(s.Needs.GPU.Devices) > 0 ||
		key == "target" && len(s.Targets) > 0
	_, reasoned := s.RequirementReasons[key]
	switch {
	case key == "" || key == "several":
		return foldErr("job_placement_invalid", "pin", "advanced.pin names exactly one of host, device or target")
	case strings.TrimSpace(p.Reason) == "":
		return foldErr("job_placement_invalid", "pin", "advanced.pin.reason is required")
	case authored && (reasoned || listed):
		selectors := map[string]string{"host": "allowed_machines, excluded_machines", "device": "needs.gpu.devices", "target": "targets"}[key]
		return foldErr("job_placement_invalid", "pin", "advanced.pin."+key+" cannot be combined with "+selectors+" or requirement_reasons."+key+"; keep only the pin")
	case s.RequirementReasons[key] != "" || beside[key] != "" || listed:
		return foldErr("job_placement_invalid", "pin", "advanced.pin."+key+" cannot be combined with a legacy selector or requirement_reasons."+key+"; keep only the pin")
	}
	switch key {
	case "host":
		s.AllowedMachines = []string{value}
	case "device":
		g := GPUSelection{}
		if s.Needs.GPU != nil {
			g = *s.Needs.GPU
		}
		g.Devices = []string{value}
		s.Needs.GPU = &g
	case "target":
		parts := strings.Split(value, "/")
		if len(parts) > 3 || parts[0] == "" {
			return foldErr("job_placement_invalid", "pin", "advanced.pin.target is os/arch/platform, for example linux/amd64/cuda")
		}
		parts = append(parts, "", "")
		s.Targets = []ExecutionTarget{{OS: parts[0], Arch: parts[1], Platform: parts[2]}}
	}
	s.RequirementReasons = maps.Clone(s.RequirementReasons)
	if s.RequirementReasons == nil {
		s.RequirementReasons = map[string]string{}
	}
	s.RequirementReasons[key] = p.Reason
	return nil
}

func foldErr(code, field, msg string) error {
	return &APIError{Status: 400, Code: code, Field: field, Message: msg}
}

// NormalizeClass checks the legacy priority alias and fills the job class
// identically for placement advice and admission.
func (s *Spec) NormalizeClass() error {
	legacy := []string{"production", "deadline", "experiment"}
	if s.Priority != "" && !slices.Contains(legacy, s.Priority) {
		return foldErr("job_priority_invalid", "priority", "priority must be production, deadline or experiment")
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
		return foldErr("job_priority_invalid", "job_priority", "use urgent, normal or low")
	}
	if level == "low" && !s.Resumable && !s.Preemptible {
		return foldErr("job_priority_invalid", "job_priority", "low work must yield immediately: declare tested resumable saves or allow restart from scratch with --preemptible at submission")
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

// ValidateWorkerData checks the mode shared by authoring and admission.
func ValidateWorkerData(mode string) error {
	if mode != "" && mode != WorkerDataEphemeral {
		return foldErr("job_worker_data_unsupported", "worker_data", "worker_data must be empty (the default) or ephemeral")
	}
	return nil
}

// ValidateRecovery checks whether the job can keep checkpoints under its data policy.
func (s *Spec) ValidateRecovery() error {
	var findings []error
	extension := s.Extension != "" || s.ExtensionDigest != ""
	individual := s.Resumable && !extension && s.FanOut == nil && s.After == nil && s.WorkerData == ""
	if !(individual && s.CheckpointPolicy == "local_files" || !individual && s.CheckpointPolicy == "") {
		findings = append(findings, foldErr(CodeCheckpointPolicy, "checkpoint", "a resumable individual plain command declares advanced.checkpoint: local_files; other jobs declare no checkpoint"))
	}
	if err := ValidateWorkerData(s.WorkerData); err != nil {
		findings = append(findings, err)
	} else if s.WorkerData == WorkerDataEphemeral && s.Resumable {
		findings = append(findings, foldErr("job_worker_data_unsupported", "worker_data", "ephemeral worker data requires non-resumable work"))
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

// SharedFiles is a file list that many jobs stage. Its cache keys and sizes
// are worked out once for all of them.
type SharedFiles struct {
	Files FileManifest

	once   sync.Once
	keys   []string
	copies uint64
	sizes  map[string]uint64
}

func (s *SharedFiles) price() {
	s.once.Do(func() {
		s.sizes = make(map[string]uint64, len(s.Files))
		for _, f := range s.Files {
			key, size := FileKey(f), uint64(max(0, f.SizeBytes))
			s.copies = AddBytes(s.copies, size)
			s.sizes[key] = max(s.sizes[key], size)
		}
		s.keys = slices.Sorted(maps.Keys(s.sizes))
	})
}

// Keys are the files' cache keys, sorted and unique. The caller must not
// change them.
func (s *SharedFiles) Keys() []string {
	s.price()
	return s.keys
}

func (s *SharedFiles) disk() (copies uint64, sizes map[string]uint64) {
	s.price()
	return s.copies, s.sizes
}

func identity(parts ...string) string {
	sum := sha256.Sum256([]byte(strings.Join(parts, "\n")))
	return hex.EncodeToString(sum[:])
}
