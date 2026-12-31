package contract

import (
	"fmt"
	"maps"
	"path"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"time"
)

var (
	keyPattern   = regexp.MustCompile(`^[A-Za-z0-9._:-]{1,128}$`)
	piecePattern = regexp.MustCompile(`^[a-z0-9][a-z0-9._-]{0,63}$`)
	platforms    = []string{"cuda", "xpu", "metal", "cpu", "fake"}
)

// PiecePrefix names a piece's own stored files in a fan-out spec.
const PiecePrefix = ".myce-pieces/"

func ValidSubmissionKey(key string) bool { return keyPattern.MatchString(key) }

// ValidateSubmissionKey allows an unkeyed request but checks any supplied key.
func (s *Spec) ValidateSubmissionKey() error {
	if s.SubmissionKey != "" && !ValidSubmissionKey(s.SubmissionKey) {
		return &APIError{Status: 400, Code: CodeSubmissionInvalid, Message: "submission key must be 1-128 characters from A-Z, a-z, 0-9, dot, underscore, colon or hyphen"}
	}
	return nil
}

// PrepareJob normalizes a folded command or resident without accessing the queue.
func (s Spec) PrepareJob() (Spec, error) {
	s.FoldDiagnostics()
	classErr := normalizeClass(&s)
	return s, ValidationErrors(classErr, s.ValidateSubmissionPriority(), s.ValidateJob())
}

// ValidateResumeCompatibility checks the author's restore evidence against
// the frozen recipe, before a worker chooses a cache or an isolated image.
// Plain variants share a lock. Extensions qualify each native environment.
func (s *Spec) ValidateResumeCompatibility(variants []Variant) error {
	r := s.ResumeCompatibility
	if r == nil {
		return nil
	}
	invalid := func(message string) error {
		return foldErr(CodeCheckpointPolicy, "resume_compatibility", message)
	}
	if !s.Resumable && !s.Preemptible {
		return invalid("resume_compatibility requires resumable or preemptible work")
	}
	if !piecePattern.MatchString(r.CheckpointFormat) || !piecePattern.MatchString(r.ResultContract) || len(r.Targets) == 0 {
		return invalid("supply checkpoint_format, result_contract and tested resume targets")
	}
	environment := "none"
	if s.Extension != "" || s.ExtensionDigest != "" {
		environment = "qualified"
	} else if s.Environment.LockFile != "" {
		if len(variants) == 0 || variants[0].Environment == nil || variants[0].Environment.Key == "" {
			return invalid("verify the locked environment before declaring resume targets")
		}
		environment = variants[0].Environment.Key
	}
	seen := make(map[ExecutionTarget]bool)
	for _, proof := range r.Targets {
		t := proof.Target
		if seen[t] || !piecePattern.MatchString(t.OS) || !piecePattern.MatchString(t.Arch) ||
			!slices.Contains(platforms, t.Platform) || !piecePattern.MatchString(proof.ResultCheck) {
			return invalid("each tested target requires a unique exact OS, architecture, platform and a named result_check")
		}
		if proof.Environment != environment {
			return invalid("retest restores with the current environment before declaring environment " + environment)
		}
		seen[t] = true
	}
	return nil
}

func normalizeClass(s *Spec) error {
	if strings.TrimSpace(s.Project) == "" || strings.Contains(s.Project, "/") {
		return foldErr("job_project_invalid", "project", "project is required and cannot contain a slash")
	}
	return s.NormalizeClass()
}

// ValidateTranslation is shared by the submitting client and the queue.
func (s Spec) ValidateTranslation() error {
	if s.Needs.Translate == "" {
		return nil
	}
	invalid := func(why string) error { return foldErr("job_translation_invalid", "needs.translate", why) }
	switch {
	case s.EffectiveClass() == "production":
		return invalid("CUDA translation is unavailable for production jobs")
	case s.WorkerData != "" || s.Advanced != nil && s.Advanced.WorkerData != "":
		return invalid("CUDA translation is unavailable for private or customer data")
	case s.Needs.Translate != "cuda":
		return invalid("use cuda to translate a CUDA PyTorch command to Metal")
	case s.Extension != "" || s.ExtensionDigest != "" || s.Pipeline != nil || s.AuthoringOrigin == "pipeline_replica" ||
		s.After != nil || s.FanOut != nil || s.Resumable || s.Execution != nil || len(s.Run.Sidecars) != 0:
		return invalid("CUDA translation requires a single plain command")
	case !slices.Equal(s.Needs.Platform.Required, []string{"metal"}) || s.AllowCPUFallback ||
		s.Needs.Platform.Any || len(s.Needs.Platform.Preferred) != 0:
		return invalid("CUDA translation requires needs.platform: metal")
	case slices.Contains(s.Environment.Platforms, FormCUDAOnMetal) ||
		slices.ContainsFunc(s.Targets, func(t ExecutionTarget) bool { return t.Platform == FormCUDAOnMetal }):
		return invalid("use metal in target and environment platform selectors; cuda-on-metal is reserved")
	}
	return nil
}

// ValidateTranslation checks the opt-in against the spec and current project policy.
func (p Policy) ValidateTranslation(s Spec) error {
	if err := s.ValidateTranslation(); err != nil {
		return err
	}
	if _, restricted := p.StoredOn[s.Project]; s.Needs.Translate != "" && restricted {
		return foldErr("job_translation_invalid", "needs.translate", "CUDA translation is unavailable for projects with data residency rules")
	}
	return nil
}

// ValidateJob checks the command and its bindings after folding.
func (s *Spec) ValidateJob() error {
	var findings []error
	extension := s.Extension != "" || s.ExtensionDigest != ""
	findings = append(findings, s.ValidateReferences(), s.ValidateTranslation())
	hasRun, hasExec := len(s.Run.Command) > 0, s.Execution != nil && len(s.Execution.Main.Command) > 0
	if hasRun && hasExec || !hasRun && !hasExec && !extension {
		findings = append(findings, foldErr("job_execution_invalid", "run", "run or execution must describe one command"))
	} else if !extension && hasRun && s.Run.Command[0] == "" {
		findings = append(findings, foldErr("job_execution_invalid", "run.command", "run.command needs a nonempty executable"))
	} else if !extension && s.Execution != nil && (!hasExec || s.Execution.Main.Command[0] == "") {
		findings = append(findings, foldErr("job_execution_invalid", "execution.main.command", "execution.main.command needs a nonempty executable"))
	}
	workdirs := []string{s.Run.Workdir}
	if s.Execution != nil {
		workdirs = append(workdirs, s.Execution.Main.Workdir)
	}
	for _, wd := range workdirs {
		if wd != "" && !filepath.IsAbs(wd) && !filepath.IsLocal(wd) {
			findings = append(findings, foldErr("workdir_invalid", "run.workdir", fmt.Sprintf("working directory %q leaves the staged source", wd)))
		}
	}
	switch s.Isolation {
	case "", "sandboxed", "ci":
	case "unsandboxed":
		if strings.TrimSpace(s.Reason) == "" {
			findings = append(findings, foldErr("job_execution_invalid", "isolation", "isolation: unsandboxed needs a reason"))
		}
	default:
		findings = append(findings, foldErr("job_execution_invalid", "isolation", "isolation must be sandboxed, ci or unsandboxed"))
	}
	findings = append(findings, s.ValidateRecovery())
	p := s.Needs.Platform
	for _, name := range append(slices.Clone(p.Required), p.Preferred...) {
		if !slices.Contains(platforms, name) {
			findings = append(findings, foldErr("job_platform_invalid", "needs.platform", "unknown platform "+name))
		}
	}
	if p.Any && len(p.Required) > 0 || len(p.Required) > 0 && len(p.Preferred) > 0 {
		findings = append(findings, foldErr("job_platform_invalid", "needs.platform", "needs.platform takes one of a platform, required, preferred or any"))
	}
	for _, tool := range s.Needs.Tools {
		if strings.TrimSpace(tool) == "" {
			findings = append(findings, foldErr("job_platform_invalid", "needs.tools", "each required tool must have a name"))
		}
	}
	if len(s.ToolHints) > 24 || slices.ContainsFunc(s.ToolHints, func(tool string) bool {
		return tool == "" || len(tool) > 80 || strings.ContainsAny(tool, "\x00\r\n/\\;:")
	}) {
		findings = append(findings, foldErr("job_platform_invalid", "tool_hints", "expected up to 24 executable names"))
	}
	if field, message := s.Needs.GPU.Invalid(); field != "" {
		findings = append(findings, foldErr("gpu_selector_invalid", "needs.gpu."+field, message))
	}
	if s.AllowCPUFallback && (extension || s.Needs.RequiresDevice(true)) {
		findings = append(findings, foldErr("job_placement_invalid", "allow_cpu_fallback", "allow_cpu_fallback applies to plain commands without a device minimum or device pin"))
	}
	for _, v := range []struct{ field, text string }{{"wall_time", s.WallTime}, {"checkpoint_grace", s.CheckpointGrace}, {"start_window", s.StartWindow}} {
		field, text := v.field, v.text
		if text == "" {
			continue
		}
		d, err := time.ParseDuration(text)
		if err != nil || d <= 0 {
			findings = append(findings, foldErr(CodeRequestInvalid, field, field+" must be a positive duration"))
		}
	}
	if s.MemoryLimitGB != nil && s.ColdRAMLimit() == 0 {
		findings = append(findings, foldErr(CodeRequestInvalid, "memory_limit_gb", "memory_limit_gb must represent at least one byte and less than 16 EiB"))
	}
	if f := s.FanOut; f != nil {
		// The persisted demand membership encodes the parent and up to
		// 256 pieces. Concurrency can never exceed the pieces available.
		if len(f.Pieces) == 0 || len(f.Pieces) > 256 {
			findings = append(findings, foldErr(CodeRequestInvalid, "pieces", "pieces takes 1 to 256 pieces"))
		}
		if f.MaxConcurrency < 0 {
			findings = append(findings, foldErr(CodeRequestInvalid, "max_concurrency", "max_concurrency must be nonnegative"))
		}
		seen := map[string]bool{}
		for _, p := range f.Pieces {
			if !piecePattern.MatchString(p.Key) || seen[p.Key] {
				findings = append(findings, foldErr(CodeRequestInvalid, "pieces", "piece keys must be unique lowercase names"))
			}
			seen[p.Key] = true
		}
		for _, name := range slices.Sorted(maps.Keys(s.Files)) {
			if rest, ok := strings.CutPrefix(name, PiecePrefix); ok {
				key, dest, _ := strings.Cut(rest, "/")
				if !seen[key] || dest == "" {
					findings = append(findings, foldErr(CodeRequestInvalid, "files", "stored piece file "+name+" must be "+PiecePrefix+"KEY/DEST"))
				}
			}
		}
	}
	if a := s.After; a != nil {
		if a.Job == "" || len(a.Outputs) == 0 || s.FanOut != nil && a.Piece != "" {
			findings = append(findings, foldErr(CodeRequestInvalid, "after", "after names one producer job and maps its outputs; a fan-out consumer takes the whole producer"))
		}
		for _, local := range slices.Sorted(maps.Keys(a.Outputs)) {
			source := a.Outputs[local]
			if !cleanName(local) || !cleanName(source) {
				findings = append(findings, foldErr(CodeRequestInvalid, "after", fmt.Sprintf("after mapping %q -> %q needs clean relative names", local, source)))
			}
			if _, ok := s.Files[local]; ok {
				findings = append(findings, foldErr(CodeRequestInvalid, "after", "after input "+local+" overlaps a job file"))
			}
		}
	}
	return ValidationErrors(findings...)
}

func cleanName(name string) bool {
	return name != "" && !path.IsAbs(name) && path.Clean(name) == name && name != "." && !strings.HasPrefix(name, "../") && name != ".."
}
