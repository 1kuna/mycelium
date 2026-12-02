package myce

import (
	"fmt"
	"log"
	"net/http"
	"strings"
)

// One release only (MY-69, MY-42): the previous release's registered
// extensions are kept read-only so jobs that still name one keep running,
// translated into an entry job with variants. Nothing registers new ones.
// Delete this file, Spec.Extension/ExtensionDigest/Kind/Program/
// ExtensionCheck and Spec.SourceBundle in the next release.

// Extension is a stored registration from the previous release.
type Extension struct {
	RequirementReasons map[string]string `json:"requirement_reasons,omitempty"`
	Isolation          string            `json:"isolation,omitempty"`
	Reason             string            `json:"reason,omitempty"`
	SandboxDefault     bool              `json:"sandbox_default,omitempty"`
	Outputs            []string          `json:"outputs,omitempty"`
	Assets             FileManifest      `json:"assets,omitempty"`
	DefaultClass       string            `json:"default_class,omitempty"`
	Variants           []legacyVariant   `json:"variants,omitempty"`
	Name               string            `json:"name"`
	Version            string            `json:"version"`
	Platforms          []string          `json:"platforms"`
	Kinds              []string          `json:"kinds,omitempty"`
	ProgramTypes       []string          `json:"program_types,omitempty"`
	Resumable          bool              `json:"resumable,omitempty"`
	Run                []string          `json:"run"`
	Files              map[string][]byte `json:"files,omitempty"`
	FilesRef           *FileRef          `json:"files_ref,omitempty"`
	Digest             string            `json:"digest"`
}

type legacyVariant struct {
	References   map[string]WorkReference     `json:"references,omitempty"`
	Target       ExecutionTarget              `json:"target"`
	Environments map[string]EnvironmentRecipe `json:"environments,omitempty"`
	Needs        ResourceNeeds                `json:"needs"`
	Execution    ExecutionSpec                `json:"execution"`
	Setup        []string                     `json:"setup,omitempty"`
}

// legacySelector reports a job that still names a registration. A translated
// job keeps Extension (name@version) only to find its previous cache.
func legacySelector(s Spec) bool {
	return (s.Extension != "" || s.ExtensionDigest != "") && len(s.Variants) == 0 || s.Kind != "" || len(s.Program) > 0 || len(s.ExtensionCheck) > 0
}

// retiredSelector holds a retired program or extension_check object only so
// the submission can be refused with the convert command.
type retiredSelector map[string]any

type legacySelection struct {
	Digest string `json:"digest"`
}

func legacyExtensionWorks(e Extension) []string {
	out := []string{}
	if len(e.Variants) > 0 {
		out = append(out, "extension:"+e.Name)
	}
	for _, k := range e.Kinds {
		out = append(out, "kind:"+k)
	}
	for _, p := range e.ProgramTypes {
		out = append(out, "program:"+p)
	}
	return out
}

func convertCommand(project, name string) string {
	if project == "" {
		project = "PROJECT"
	}
	if name == "" {
		name = "NAME"
	}
	return fmt.Sprintf("myce adapter convert --extension EXTENSION_FOLDER --project %s --out .mycelium/converted.yaml --apply, move the entry into .mycelium/adapter.yaml, then submit with myce run --entry %s (docs/adapter.md#move-extensions-to-entries)", project, name)
}

func extensionRetired(project, name, why string) error {
	return &HTTPError{Status: http.StatusBadRequest, Code: "extension_retired", Message: "extensions are retired; adapter entries with variants replace them (MY-22): " + why + "; convert it once: " + convertCommand(project, name)}
}

// translateLegacyExtension rewrites a job that names a registration into the
// entry job that registration describes. Caller holds q.mu (read).
func (q *Queue) translateLegacyExtension(s *Spec) error {
	if !legacySelector(*s) {
		return nil
	}
	name, _, _ := strings.Cut(s.Extension, "@")
	switch {
	case s.Kind != "" || len(s.Program) > 0:
		return extensionRetired(s.Project, name, "kind and program selectors no longer pick an implementation")
	case len(s.ExtensionCheck) > 0:
		return extensionRetired(s.Project, name, "per-host qualification checks are replaced by production parity (myce parity add)")
	case s.Variants != nil || s.Work != "":
		return extensionRetired(s.Project, name, "a job names an extension or carries variants, not both")
	}
	var match *Extension
	for key, e := range q.s.Extensions {
		_, _, versioned := strings.Cut(s.Extension, "@")
		if s.Extension != "" && (versioned && key != s.Extension || !versioned && e.Name != name) || s.ExtensionDigest != "" && e.Digest != s.ExtensionDigest {
			continue
		}
		if match != nil {
			return extensionRetired(s.Project, name, "the reference matches several registered versions; name one with name@version")
		}
		e := e
		match = &e
	}
	if match == nil {
		return extensionRetired(s.Project, name, "no registered version matches "+s.Extension+s.ExtensionDigest)
	}
	return translateFromRegistration(s, *match)
}

// translateFromRegistration rewrites the spec into the entry job registration
// e describes, keeping its environment recipes (and their cache keys) and its
// digest (and so its learned memory) unchanged.
func translateFromRegistration(s *Spec, e Extension) error {
	switch {
	case len(e.Variants) == 0:
		return extensionRetired(s.Project, e.Name, e.Name+"@"+e.Version+" has no exact OS/arch/platform variants to translate")
	case len(e.Assets) > 0:
		return extensionRetired(s.Project, e.Name, e.Name+"@"+e.Version+" uses assets; entries take large files as inputs")
	case e.FilesRef == nil:
		return extensionRetired(s.Project, e.Name, e.Name+"@"+e.Version+" has no frozen source")
	case s.Resumable && !e.Resumable:
		return extensionRetired(s.Project, e.Name, e.Name+"@"+e.Version+" is not resumable")
	case len(s.Run.Env) > 0:
		return extensionRetired(s.Project, e.Name, "variant jobs use the variant's execution env")
	}
	work := "extension:" + e.Name
	s.Work = e.Name
	s.Variants = make([]Variant, 0, len(e.Variants))
	for _, lv := range e.Variants {
		v := Variant{Target: lv.Target, Environments: lv.Environments, Needs: lv.Needs, Execution: sourcePlaceholders(lv.Execution), Setup: expandArgs(lv.Setup, legacySourceReplacer)}
		if ref, ok := lv.References[work]; ok {
			v.Reference = &ref
		}
		s.Variants = append(s.Variants, v)
	}
	ref := *e.FilesRef
	s.SourceBundle, s.VariantDigest = &ref, e.Digest
	s.Extension, s.ExtensionDigest = e.Name+"@"+e.Version, ""
	s.Isolation, s.Reason = e.Isolation, e.Reason
	if e.Isolation == "" {
		if e.SandboxDefault {
			s.Isolation = "sandboxed"
		} else {
			s.Isolation, s.Reason = "unsandboxed", legacyIsolationReason
		}
	}
	if len(s.Outputs) == 0 && len(e.Outputs) > 0 {
		s.Outputs = map[string]string{}
		for _, name := range e.Outputs {
			s.Outputs[name] = "results"
		}
	}
	if s.Class == "" && s.Priority == "" {
		s.Class = e.DefaultClass
	}
	for k, v := range e.RequirementReasons {
		if s.RequirementReasons == nil {
			s.RequirementReasons = map[string]string{}
		}
		if _, ok := s.RequirementReasons[k]; !ok {
			s.RequirementReasons[k] = v
		}
	}
	normalizeVariantJob(s)
	return nil
}

var legacySourceReplacer = strings.NewReplacer("{extension}", "{source}")

func sourcePlaceholders(e ExecutionSpec) ExecutionSpec {
	out := e
	out.Main.Command = expandArgs(e.Main.Command, legacySourceReplacer)
	out.Main.Workdir = legacySourceReplacer.Replace(e.Main.Workdir)
	out.Main.Env = replaceValues(e.Main.Env, legacySourceReplacer)
	out.Sidecars = nil
	for _, side := range e.Sidecars {
		side.Command = expandArgs(side.Command, legacySourceReplacer)
		side.Env = replaceValues(side.Env, legacySourceReplacer)
		out.Sidecars = append(out.Sidecars, side)
	}
	return out
}

func replaceValues(m map[string]string, r *strings.Replacer) map[string]string {
	if m == nil {
		return nil
	}
	out := make(map[string]string, len(m))
	for k, v := range m {
		out[k] = r.Replace(v)
	}
	return out
}

// translateStoredJobs converts every job the previous release stored with a
// registration (live, retained and keyed answers), in memory at load and
// before learned memory is read, so history, parity evidence and learned
// memory keep their identities. Each job uses its own frozen registration
// copy. Live jobs are persisted, or failed when they cannot translate, by
// settleTranslatedJobs in the first startup transaction.
func (q *Queue) translateStoredJobs() {
	visit := func(j *Job) {
		if j == nil || !legacySelector(j.Spec) && len(j.LegacyExtensions) == 0 {
			return
		}
		var source *Extension
		for i := range j.LegacyExtensions {
			e := &j.LegacyExtensions[i]
			if j.LegacyExtension != nil && e.Digest == j.LegacyExtension.Digest || j.LegacyExtension == nil && len(j.LegacyExtensions) == 1 {
				source = e
			}
		}
		spec := j.Spec
		var err error
		switch {
		case !legacySelector(spec):
		case source != nil && spec.Kind == "" && len(spec.Program) == 0 && len(spec.ExtensionCheck) == 0:
			err = translateFromRegistration(&spec, *source)
		default:
			err = q.translateLegacyExtension(&spec)
		}
		if err == nil {
			j.Spec = spec
			j.Variant = legacyVariantTarget(j, q.s.Machines[j.Machine])
		} else if !terminal(j.State) {
			if q.legacyFailures == nil {
				q.legacyFailures = map[string]string{}
			}
			q.legacyFailures[j.ID] = err.Error()
		}
		j.LegacyExtensions, j.LegacyExtension = nil, nil
		if !terminal(j.State) {
			q.legacyTranslated = append(q.legacyTranslated, j.ID)
		}
	}
	for _, j := range q.s.Jobs {
		visit(j)
	}
	for _, record := range q.s.Submissions {
		visit(record.Job)
	}
}

// legacyVariantTarget is the variant target a started or finished attempt
// ran: its recorded timing key, else its machine, else the only variant.
func legacyVariantTarget(j *Job, m *Machine) *ExecutionTarget {
	if j.State == "queued" || len(j.Spec.Variants) == 0 {
		return nil
	}
	if t := j.Timing; t != nil && t.Key != nil && j.Spec.variant(t.Key.Target) != nil {
		target := t.Key.Target
		return &target
	}
	if m != nil {
		if target := machineTarget(allocationMachine(m, j.AllocatedDevices)); j.Spec.variant(target) != nil {
			return &target
		}
	}
	if len(j.Spec.Variants) == 1 {
		target := j.Spec.Variants[0].Target
		return &target
	}
	return nil
}

// settleTranslatedJobs persists live translated jobs and fails queued jobs
// whose registration cannot translate, with the convert command, rather than
// leaving them unrunnable. A started attempt finishes as it is.
func (q *Queue) settleTranslatedJobs() {
	for _, id := range q.legacyTranslated {
		j := q.s.Jobs[id]
		if j == nil {
			continue
		}
		q.touchJob(id)
		if why, failed := q.legacyFailures[id]; failed && j.State == "queued" {
			now := q.clock.Now()
			j.State, j.Reason, j.FinishedAt = "failed", why, &now
			log.Printf("event=extension_job_untranslatable job=%s: %s", id, why)
		}
	}
	q.legacyTranslated, q.legacyFailures = nil, nil
}
