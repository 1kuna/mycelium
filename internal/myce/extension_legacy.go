package myce

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"log"
	"maps"
	"net/http"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strings"

	"gopkg.in/yaml.v3"
)

// One release only (MY-69, MY-42): registered extensions keep working where
// they translate. A translatable version still registers (with the
// extension_deprecated finding), and jobs naming one run as the entry job it
// describes.
// Delete this file, Spec.Extension/ExtensionDigest/Kind/Program/
// ExtensionCheck and Spec.SourceBundle in the next release.

// Extension is a stored registration in the previous release's wire form,
// kept whole so a queue-only rollback still places and qualifies its jobs.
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
	Purpose            string            `json:"purpose"`
	Platforms          []string          `json:"platforms"`
	Kinds              []string          `json:"kinds,omitempty"`
	ProgramTypes       []string          `json:"program_types,omitempty"`
	MemoryGB           float64           `json:"memory_gb"`
	HostMemoryGB       float64           `json:"host_memory_gb,omitempty"`
	Resumable          bool              `json:"resumable,omitempty"`
	Setup              []string          `json:"setup,omitempty"`
	Run                []string          `json:"run"`
	Check              []string          `json:"check,omitempty"`
	Baselines          json.RawMessage   `json:"baselines,omitempty"`
	PlatformBaselines  json.RawMessage   `json:"platform_baselines,omitempty"`
	Notes              string            `json:"notes,omitempty"`
	Files              map[string][]byte `json:"files,omitempty"`
	FilesRef           *FileRef          `json:"files_ref,omitempty"`
	Digest             string            `json:"digest"`

	ProductionParityRequired bool `json:"production_parity_required,omitempty"`
}

type legacyVariant struct {
	Quality      json.RawMessage              `json:"quality,omitempty"`
	References   map[string]WorkReference     `json:"references,omitempty"`
	Target       ExecutionTarget              `json:"target"`
	Environments map[string]EnvironmentRecipe `json:"environments,omitempty"`
	Needs        ResourceNeeds                `json:"needs"`
	Execution    ExecutionSpec                `json:"execution"`
	Setup        []string                     `json:"setup,omitempty"`
	Check        []string                     `json:"check,omitempty"`
	Baselines    json.RawMessage              `json:"baselines,omitempty"`
}

// legacySelector reports a job that still names a registration. A translated
// job keeps Extension (name@version) only to find its previous cache.
func legacySelector(s Spec) bool {
	return (s.Extension != "" || s.ExtensionDigest != "") && len(s.Variants) == 0 || s.Kind != "" || s.Program != nil || s.ExtensionCheck != nil
}

// retiredProgram and retiredCheck hold a retired program or extension_check
// object only so the submission can be refused with the convert command. They
// keep the previous release's fields and order, which are part of a keyed
// submission's fingerprint.
type retiredProgram struct {
	Type string   `json:"type" yaml:"type"`
	File string   `json:"file" yaml:"file"`
	Args []string `json:"args,omitempty" yaml:"args,omitempty"`
}

type retiredCheck struct {
	Reserve   *ReservationOptions `json:"reserve,omitempty" yaml:"reserve,omitempty"`
	Work      string              `json:"work" yaml:"work"`
	Directory string              `json:"directory" yaml:"directory"`
	Timeout   string              `json:"timeout,omitempty" yaml:"timeout,omitempty"`
	Automatic json.RawMessage     `json:"automatic,omitempty" yaml:"-"`
}

type legacySelection struct {
	Name    string `json:"name"`
	Version string `json:"version"`
	Digest  string `json:"digest"`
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
func (q *Queue) translateLegacyExtension(s *Spec) (*Extension, error) {
	if !legacySelector(*s) {
		return nil, nil
	}
	name, _, _ := strings.Cut(s.Extension, "@")
	switch {
	case s.Kind != "" || s.Program != nil:
		return nil, extensionRetired(s.Project, name, "kind and program selectors no longer pick an implementation")
	case s.ExtensionCheck != nil:
		return nil, extensionRetired(s.Project, name, "per-host qualification checks are replaced by production parity (myce parity add)")
	case s.Variants != nil || s.Work != "":
		return nil, extensionRetired(s.Project, name, "a job names an extension or carries variants, not both")
	}
	var match *Extension
	for key, e := range q.s.Extensions {
		_, _, versioned := strings.Cut(s.Extension, "@")
		if s.Extension != "" && (versioned && key != s.Extension || !versioned && e.Name != name) || s.ExtensionDigest != "" && e.Digest != s.ExtensionDigest {
			continue
		}
		if match != nil {
			return nil, extensionRetired(s.Project, name, "the reference matches several registered versions; name one with name@version")
		}
		e := e
		match = &e
	}
	if match == nil {
		return nil, extensionRetired(s.Project, name, "no registered version matches "+s.Extension+s.ExtensionDigest)
	}
	return match, translateFromRegistration(s, *match)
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
	// The selector stays as the previous release stored it, for rollback.
	s.Extension, s.ExtensionDigest = e.Name+"@"+e.Version, e.Digest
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
		if j == nil || !legacySelector(j.Spec) {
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
		case source != nil && spec.Kind == "" && spec.Program == nil && spec.ExtensionCheck == nil:
			err = translateFromRegistration(&spec, *source)
		default:
			_, err = q.translateLegacyExtension(&spec)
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
		// The frozen copy stays for one release so a queue-only rollback
		// (MY-42) still places the job; the release that removes translation
		// deletes it.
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

// LegacyExtensionFile is the retired extension.yaml grammar, read only to
// register a translatable version and to convert folders for one release.
type LegacyExtensionFile struct {
	RequirementReasons map[string]string                    `yaml:"requirement_reasons,omitempty"`
	Isolation          string                               `yaml:"isolation,omitempty"`
	Reason             string                               `yaml:"reason,omitempty"`
	Outputs            []string                             `yaml:"outputs,omitempty"`
	Assets             FileManifest                         `yaml:"assets,omitempty"`
	DefaultClass       string                               `yaml:"default_class,omitempty"`
	Variants           []LegacyExtensionVariant             `yaml:"variants,omitempty"`
	Name               string                               `yaml:"name"`
	Version            string                               `yaml:"version"`
	Purpose            string                               `yaml:"purpose"`
	Platforms          []string                             `yaml:"platforms"`
	Kinds              []string                             `yaml:"kinds,omitempty"`
	ProgramTypes       []string                             `yaml:"program_types,omitempty"`
	MemoryGB           float64                              `yaml:"memory_gb"`
	HostMemoryGB       float64                              `yaml:"host_memory_gb,omitempty"`
	Resumable          bool                                 `yaml:"resumable,omitempty"`
	Setup              []string                             `yaml:"setup,omitempty"`
	Run                []string                             `yaml:"run"`
	Check              []string                             `yaml:"check,omitempty"`
	Baselines          map[string]LegacyBaseline            `yaml:"baselines,omitempty"`
	PlatformBaselines  map[string]map[string]LegacyBaseline `yaml:"platform_baselines,omitempty"`
	Notes              string                               `yaml:"notes,omitempty"`
}

type LegacyExtensionVariant struct {
	Quality      any                          `yaml:"quality,omitempty"`
	References   map[string]WorkReference     `yaml:"references,omitempty"`
	Target       ExecutionTarget              `yaml:"target"`
	Environments map[string]EnvironmentRecipe `yaml:"environments,omitempty"`
	Needs        ResourceNeeds                `yaml:"needs"`
	Execution    ExecutionSpec                `yaml:"execution"`
	Setup        []string                     `yaml:"setup,omitempty"`
	Check        []string                     `yaml:"check,omitempty"`
	Baselines    map[string]LegacyBaseline    `yaml:"baselines,omitempty"`
}

type LegacyBaseline struct {
	Input     string  `json:"input" yaml:"input"`
	Output    string  `json:"output" yaml:"output"`
	Measure   string  `json:"measure" yaml:"measure"`
	Absolute  float64 `json:"absolute,omitempty" yaml:"absolute,omitempty"`
	Relative  float64 `json:"relative,omitempty" yaml:"relative,omitempty"`
	Native    string  `json:"native" yaml:"native"`
	Variation string  `json:"variation" yaml:"variation"`
}

// ExtensionRegistration answers a previous-release registration: accepted,
// with the extension_deprecated finding and the convert command.
type ExtensionRegistration struct {
	OK       bool     `json:"ok"`
	Finding  string   `json:"finding,omitempty"`
	Warnings []string `json:"warnings,omitempty"`
}

// ReadExtensionFolder reads an extension folder's regular files by relative
// name, for myce extension add.
func ReadExtensionFolder(folder string) (map[string][]byte, error) {
	files := map[string][]byte{}
	err := filepath.WalkDir(folder, func(p string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		if !d.Type().IsRegular() {
			return errors.New("extension files must be regular (no symlinks)")
		}
		name, err := filepath.Rel(folder, p)
		if err != nil {
			return err
		}
		b, err := os.ReadFile(p)
		files[filepath.ToSlash(name)] = b
		return err
	})
	return files, err
}

// RegisterLegacyExtension keeps a previous-release registration working for
// one release when it can translate: the version is stored, frozen, and jobs
// naming it run as entry jobs. Anything else gets the convert command.
func (q *Queue) RegisterLegacyExtension(files map[string][]byte, requestContexts ...context.Context) (ExtensionRegistration, error) {
	ctx := requestContext(requestContexts)
	e, err := parseLegacyRegistration(files)
	if err != nil {
		return ExtensionRegistration{}, err
	}
	key := e.Name + "@" + e.Version
	q.fileLifecycle.RLock()
	defer q.fileLifecycle.RUnlock()
	unlock := requestReadLock(ctx, &q.mu)
	store, ready := q.files, q.sharedFilesReady()
	unlock()
	if store == nil || !ready {
		return ExtensionRegistration{}, sharedFileStoreUnready()
	}
	// Bulk store writes stay outside q.mu; the commit rechecks the store.
	bundle := maps.Clone(files)
	if err := store.freezeFiles(&bundle, &e.FilesRef, e.Digest, nil, ctx); err != nil {
		return ExtensionRegistration{}, err
	}
	for i := range e.Variants {
		if err := store.freezeRecipes(e.Variants[i].Environments, nil, ctx); err != nil {
			return ExtensionRegistration{}, err
		}
	}
	err = q.updateRequest(ctx, func() error {
		if q.files != store {
			return ErrStale
		}
		if old, ok := q.s.Extensions[key]; ok {
			if old.Digest != e.Digest {
				return &HTTPError{Status: http.StatusConflict, Code: "extension_version_conflict", Message: fmt.Sprintf("%s is frozen with digest %s; incoming digest %s conflicts; bump the version", key, old.Digest, e.Digest)}
			}
			return nil // An identical re-add is a no-op.
		}
		if q.s.Extensions == nil {
			q.s.Extensions = map[string]Extension{}
		}
		q.touchCatalog("extensions/" + key)
		q.s.Extensions[key] = e
		return nil
	})
	if err != nil {
		return ExtensionRegistration{}, err
	}
	why := "extension_deprecated: " + key + " is registered and its jobs run as an adapter entry with variants for one release; convert it once: " + convertCommand("PROJECT", e.Name)
	return ExtensionRegistration{OK: true, Finding: "extension_deprecated", Warnings: []string{why}}, nil
}

// parseLegacyRegistration parses and checks one folder as the previous release
// did, then requires that its jobs can translate into an entry job.
func parseLegacyRegistration(files map[string][]byte) (Extension, error) {
	for name := range files {
		if !safeRelative(name) {
			return Extension{}, extensionRetired("", "", "invalid extension file path")
		}
	}
	var f LegacyExtensionFile
	d := yaml.NewDecoder(bytes.NewReader(files["extension.yaml"]))
	d.KnownFields(true)
	if err := d.Decode(&f); err != nil {
		return Extension{}, rejectFieldRule("extension_invalid", fmt.Errorf("extension.yaml: %w", err))
	}
	if !workName.MatchString(f.Name) || !workName.MatchString(f.Version) {
		return Extension{}, rejectFieldRule("extension_invalid", errors.New("extension requires a valid name and version"))
	}
	data, err := json.Marshal(files)
	if err != nil {
		return Extension{}, err
	}
	sum := sha256.Sum256(data)
	e := Extension{RequirementReasons: f.RequirementReasons, Isolation: f.Isolation, Reason: f.Reason, SandboxDefault: true, Outputs: f.Outputs, Assets: f.Assets,
		DefaultClass: f.DefaultClass, Name: f.Name, Version: f.Version, Purpose: f.Purpose, Platforms: f.Platforms, Kinds: f.Kinds, ProgramTypes: f.ProgramTypes,
		MemoryGB: f.MemoryGB, HostMemoryGB: f.HostMemoryGB, Resumable: f.Resumable, Setup: f.Setup, Run: f.Run, Check: f.Check, Notes: f.Notes,
		Baselines: rawJSON(f.Baselines), PlatformBaselines: rawJSON(f.PlatformBaselines), ProductionParityRequired: len(f.Variants) > 1, Digest: hex.EncodeToString(sum[:])}
	if err := ValidateNativeIsolation(e.Isolation, e.Reason); err != nil {
		return Extension{}, rejectFieldRule("extension_invalid", err)
	}
	for _, v := range f.Variants {
		recipes, err := legacyVariantRecipes(v, files, e.Digest)
		if err != nil {
			return Extension{}, rejectFieldRule("extension_invalid", err)
		}
		e.Variants = append(e.Variants, legacyVariant{Quality: rawJSON(v.Quality), References: v.References, Target: v.Target, Environments: recipes, Needs: v.Needs, Execution: v.Execution, Setup: v.Setup, Check: v.Check, Baselines: rawJSON(v.Baselines)})
	}
	// Register only what jobs can run as: the translated entry job must be valid.
	e.FilesRef = &FileRef{SHA256: e.Digest, SizeBytes: int64(len(data))}
	trial := Spec{Name: e.Name, Project: "registration", Extension: e.Name + "@" + e.Version}
	if err := translateFromRegistration(&trial, e); err != nil {
		return Extension{}, err
	}
	if err := validateVariants(trial); err != nil {
		return Extension{}, extensionRetired("", e.Name, err.Error())
	}
	e.FilesRef = nil
	return e, nil
}

// legacyVariantRecipes binds a variant's environments to the lock bytes in
// the folder, exactly as the previous release keyed them, so machines reuse
// what they already prepared.
func legacyVariantRecipes(v LegacyExtensionVariant, files map[string][]byte, digest string) (map[string]EnvironmentRecipe, error) {
	out := map[string]EnvironmentRecipe{}
	for name, r := range v.Environments {
		if r.Backend == "" {
			r.Backend = "uv"
		}
		if r.Backend != "uv" && r.Backend != "pixi" {
			return nil, errors.New("unsupported environment backend")
		}
		if !safeRelative(r.LockFile) || r.Binary != "" {
			return nil, errors.New("environment requires a bundled lock_file")
		}
		filenames := []string{"requirements.txt"}
		if r.Backend == "pixi" {
			if path.Base(r.LockFile) != "pixi.lock" || (r.Manifest != "" && r.Manifest != path.Join(path.Dir(r.LockFile), "pixi.toml")) {
				return nil, errors.New("pixi requires pixi.toml beside pixi.lock")
			}
			filenames = []string{"pixi.toml", "pixi.lock"}
		} else {
			if r.Python == "" {
				return nil, errors.New("uv requires python version")
			}
			switch path.Base(r.LockFile) {
			case "uv.lock", "pyproject.toml":
				filenames = []string{"uv.lock", "pyproject.toml"}
			case "requirements.txt":
			default:
				return nil, errors.New("unsupported uv lock file")
			}
		}
		r.Files = map[string][]byte{}
		for _, file := range filenames {
			b, ok := files[path.Join(path.Dir(r.LockFile), file)]
			if !ok {
				return nil, fmt.Errorf("environment %s: missing bundled %s", name, file)
			}
			if r.Backend != "pixi" {
				r.Files[file] = slices.Clone(b)
			}
		}
		if r.Backend == "pixi" || len(r.Build) > 0 {
			for file, b := range files {
				r.Files["extension/"+file] = slices.Clone(b)
			}
		}
		r.InputDigest = digest
		target := v.Target
		r.Target, r.Platform, r.Key = &target, target.Platform, ""
		identity := r
		identity.InputDigest, identity.LockFile, identity.Manifest = "", "", ""
		r.Key = identityHash(identity)
		out[name] = r
	}
	return out, nil
}

// rawJSON keeps an authored map in the previous release's wire form.
func rawJSON[T any](v T) json.RawMessage {
	b, err := json.Marshal(v)
	if err != nil || string(b) == "null" || string(b) == "{}" {
		return nil
	}
	return b
}

// ExtensionReport is a previous-release worker's own qualification of one
// registration, in that release's wire form. For one release the queue reads it
// to serve that worker the legacy offer of a translated job it already qualified.
type ExtensionReport struct {
	Device              string           `json:"device,omitempty"`
	Host                string           `json:"host,omitempty"`
	EnvironmentIdentity string           `json:"environment_identity,omitempty"`
	CheckDigest         string           `json:"check_digest,omitempty"`
	CheckID             string           `json:"check_id,omitempty"`
	CheckState          string           `json:"check_state,omitempty"`
	Target              *ExecutionTarget `json:"target,omitempty"`
	Name                string           `json:"name"`
	Version             string           `json:"version"`
	Digest              string           `json:"digest"`
	Platform            string           `json:"platform"`
	Work                string           `json:"work"`
	Fingerprint         string           `json:"fingerprint"`
	Setup               bool             `json:"setup"`
	Qualified           bool             `json:"qualified"`
	Reason              string           `json:"reason,omitempty"`
}

// The previous release names the single fake GPU device 0 and CPU no device.
func extensionReportDevice(platform, device string) string {
	if platform == "cpu" {
		return ""
	}
	if platform == "fake" && device == "" {
		return "0"
	}
	return device
}

// legacyQualified returns the frozen registration that previous-release worker
// m reports qualified for translated job j, or nil. It follows the previous
// release's own check of a worker's reports, so the worker accepts the legacy
// offer it is served: same digest, work, platform, exact target, host, device
// and hardware fingerprint, with setup done and the check passed. Upgraded
// workers send no reports.
func legacyQualified(j *Job, m *Machine) *Extension {
	if len(j.LegacyExtensions) == 0 || m == nil || !jobBackendAllows(j, m.GPU) {
		return nil
	}
	if len(m.groupMembers) > 0 {
		var out *Extension
		for _, card := range m.groupMembers {
			e := legacyQualified(j, card)
			if e == nil || out != nil && e.Digest != out.Digest {
				return nil
			}
			out = e
		}
		return out
	}
	target := machineTarget(m)
	for i := range j.LegacyExtensions {
		e := &j.LegacyExtensions[i]
		if (j.State == "running" || j.State == "stopping") && j.LegacyExtension != nil && j.LegacyExtension.Digest != e.Digest {
			continue
		}
		if j.Spec.Resumable && !e.Resumable || !slices.ContainsFunc(e.Variants, func(v legacyVariant) bool { return v.Target == target }) {
			continue
		}
		for _, r := range m.ExtensionReports {
			if r.Work == j.Spec.workType() && r.Digest == e.Digest && r.Platform == m.GPU && r.Qualified && r.Setup &&
				r.Target != nil && *r.Target == target && r.Host != "" && r.Host == hostID(m) &&
				r.Fingerprint != "" && r.Fingerprint == m.ExtensionFingerprint &&
				(m.Devices == nil || extensionReportDevice(r.Platform, r.Device) == extensionReportDevice(m.GPU, m.Device)) {
				return e
			}
		}
	}
	return nil
}

// selectLegacyOffer records which frozen registration a previous-release
// worker runs, as the previous queue did at assignment. Replays carry it.
func selectLegacyOffer(j *Job, m *Machine) {
	if m == nil || contains(m.Capabilities, entryVariantsCapability) {
		return
	}
	if e := legacyQualified(j, m); e != nil {
		j.LegacyExtension = &legacySelection{Name: e.Name, Version: e.Version, Digest: e.Digest}
	}
}

// withdrawLegacyQualification marks m's report for j unqualified after the
// worker refused it, as the previous queue did, so it is not offered again.
func withdrawLegacyQualification(m *Machine, j *Job) {
	if j.LegacyExtension == nil {
		return
	}
	withdraw := func(reports []ExtensionReport) {
		for i := range reports {
			if reports[i].Digest == j.LegacyExtension.Digest && reports[i].Work == j.Spec.workType() {
				reports[i].Qualified = false
				reports[i].Reason = "qualification unavailable; setup/check required"
			}
		}
	}
	withdraw(m.ExtensionReports)
	for i := range m.Devices {
		withdraw(m.Devices[i].ExtensionReports)
	}
}

// hydrateLegacyOffer fills the frozen registration a previous-release worker
// was assigned with its bundle and recipes, as the previous queue delivered
// it: that worker stages the extension from these bytes.
func (s *FileStore) hydrateLegacyOffer(j *Job) error {
	if j.LegacyExtension == nil {
		return nil
	}
	for i := range j.LegacyExtensions {
		e := &j.LegacyExtensions[i]
		if e.Digest != j.LegacyExtension.Digest {
			continue
		}
		if e.FilesRef != nil && e.FilesRef.SHA256 != e.Digest {
			return errors.New("extension bundle digest mismatch")
		}
		if err := s.hydrateFiles(&e.Files, e.FilesRef); err != nil {
			return err
		}
		e.FilesRef = nil
		for v := range e.Variants {
			for name, r := range e.Variants[v].Environments {
				if err := s.hydrateRecipe(&r); err != nil {
					return err
				}
				e.Variants[v].Environments[name] = r
			}
		}
	}
	return nil
}
