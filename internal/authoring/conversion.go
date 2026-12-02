package authoring

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"

	"mycelium/internal/jobfiles"
	"mycelium/internal/myce"

	"gopkg.in/yaml.v3"
)

type ConversionSource struct {
	Kind, Path string
}

type ConversionOptions struct {
	Root, Project, Default, Output string
	Sources                        []ConversionSource
	Targets                        []myce.ExecutionTarget
}

type Conversion struct {
	YAML             []byte
	Notes            []string
	Project, Default string
}

type ConversionRefused struct{ Problems []error }

func (e *ConversionRefused) Error() string {
	return fmt.Sprintf("adapter conversion refused (%d errors); no files written", len(e.Problems))
}

// ConvertAdapter plans a conversion of explicitly named authoring inputs.
func ConvertAdapter(ctx context.Context, options ConversionOptions) (Conversion, error) {
	root, output := filepath.Clean(options.Root), options.Output
	project, def := options.Project, options.Default
	sources, targets := slices.Clone(options.Sources), slices.Clone(options.Targets)
	// Sort both sources and supplied legacy alternatives so flag order cannot
	// change the reviewed output or which errors are reported first.
	slices.SortFunc(sources, func(a, b ConversionSource) int { return strings.Compare(a.Kind+":"+a.Path, b.Kind+":"+b.Path) })
	slices.SortFunc(targets, func(a, b myce.ExecutionTarget) int {
		return strings.Compare(a.OS+"/"+a.Arch+"/"+a.Platform, b.OS+"/"+b.Arch+"/"+b.Platform)
	})
	entries := map[string]any{}
	owners := map[string]string{}
	usedTargets := map[myce.ExecutionTarget]bool{}
	var problems []error
	var report []string
	caller := "myce run --adapter ADAPTER_PATH"
	if output != "" {
		caller = "myce run --adapter " + shellQuote(output)
	}
	for _, source := range sources {
		if err := ctx.Err(); err != nil {
			return Conversion{}, err
		}
		var name, sourceProject string
		var entry map[string]any
		var sourceErrors []error
		var notes []string
		if source.Kind == "profile" {
			name, sourceProject, entry, notes, sourceErrors = convertAdapterProfile(root, source.Path)
		} else {
			name, entry, sourceErrors = convertAdapterExtension(root, source.Path, targets, usedTargets)
		}
		for _, err := range sourceErrors {
			problems = append(problems, fmt.Errorf("%s %s: %w", source.Kind, source.Path, err))
		}
		if sourceProject != "" {
			if project == "" {
				project = sourceProject
			} else if project != sourceProject {
				problems = append(problems, fmt.Errorf("profile %s: conflicting project %q (expected %q)", source.Path, sourceProject, project))
			}
		}
		if name == "" {
			continue
		}
		if previous, exists := owners[name]; exists {
			problems = append(problems, fmt.Errorf("conflicting entry name %q: %s and %s", name, previous, source.Path))
		}
		owners[name], entries[name] = source.Path, entry
		if source.Kind == "profile" {
			extra := ""
			if len(notes) > 0 {
				extra = "; " + strings.Join(notes, "; ")
			}
			report = append(report, fmt.Sprintf("profile %s -> entry %s: project -> header; check -> checks.result; default-valued fields omitted%s; remaining fields preserved. Caller: %s --entry %s (same appended argv and --input).", source.Path, name, extra, caller, name))
		} else {
			report = append(report, fmt.Sprintf("extension %s -> entry %s: directory source; default_class -> class; outputs -> filename: results; variants, environments and setup preserved, {extension} -> {source}; check, baselines and quality dropped (per-host qualification is retired; production approvals for work extension:%s carry over unchanged). Caller: %s --entry %s with explicit caller inputs. The new source digest starts fresh learned memory.", source.Path, name, name, caller, name))
		}
	}
	for _, target := range targets {
		if !usedTargets[target] {
			problems = append(problems, fmt.Errorf("--target %s/%s/%s matches no legacy source platform", target.OS, target.Arch, target.Platform))
		}
	}
	if project == "" {
		problems = append(problems, errors.New("extension sources have no project: supply --project NAME or a profile with the same project"))
	}
	if def == "" && len(entries) > 1 {
		names := make([]string, 0, len(entries))
		for name := range entries {
			names = append(names, name)
		}
		slices.Sort(names)
		def = names[0]
	}
	if output != "" {
		if _, err := os.Lstat(output); err == nil {
			problems = append(problems, fmt.Errorf("output %s already exists; choose a new file (sources are never overwritten)", output))
		} else if !os.IsNotExist(err) {
			problems = append(problems, err)
		}
	}
	if len(problems) > 0 {
		return Conversion{}, &ConversionRefused{Problems: problems}
	}
	// schema defaults to 1 and a single entry is the default.
	header := map[string]any{"project": project, "entries": entries}
	if len(entries) > 1 || def != "" && len(entries) == 1 {
		header["default"] = def
	}
	data, err := yaml.Marshal(header)
	if err != nil {
		return Conversion{}, err
	}
	if _, err = DecodeAdapter(data); err != nil {
		return Conversion{}, &ConversionRefused{Problems: []error{fmt.Errorf("converted adapter cannot represent these sources: %w", err)}}
	}

	if def == "" {
		for name := range entries {
			def = name // The only entry.
		}
	}
	return Conversion{YAML: data, Notes: report, Project: project, Default: def}, nil
}

// Write creates a reviewed conversion exclusively, including across concurrent writers.
func (plan Conversion) Write(ctx context.Context, path string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	file, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0644)
	if err != nil {
		return fmt.Errorf("cannot create adapter (no files overwritten): %w", err)
	}
	_, writeErr := file.Write(plan.YAML)
	if err = errors.Join(writeErr, file.Sync(), file.Close()); err != nil {
		return fmt.Errorf("creating adapter failed; inspect new file %s: %w", path, err)
	}
	return nil
}

// Use strict typed decoding to retain the old grammar, and the authored map to
// retain scalar/catalog forms, explicit zeros, and existing inline recipes.
func readConversionYAML(path string, value any) (map[string]any, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	data, err := io.ReadAll(io.LimitReader(f, (1<<20)+1))
	if err != nil {
		return nil, err
	}
	if len(data) > 1<<20 {
		return nil, errors.New("description exceeds 1 MiB")
	}
	d := yaml.NewDecoder(bytes.NewReader(data))
	d.KnownFields(true)
	if err := d.Decode(value); err != nil {
		return nil, err
	}
	var extra any
	if d.Decode(&extra) != io.EOF {
		return nil, errors.New("expected one YAML description")
	}
	var authored map[string]any
	err = yaml.Unmarshal(data, &authored)
	return authored, err
}

// legacyProfile is the retired profile grammar, read only to convert it.
// Delete it with the converter's --profile source once consumers converted.
type legacyProfile struct {
	myce.Spec   `yaml:",inline"`
	Source      jobfiles.Source `yaml:"source"`
	Check       []string        `yaml:"check"`
	MemoryClass string          `yaml:"memory_class,omitempty"`
}

// convertAdapterProfile emits the minimal entry: fields equal to the adapter
// defaults (name, class experiment, default needs, source git HEAD, no check)
// are omitted. Targets are kept so the converted job places as before.
func convertAdapterProfile(root, path string) (string, string, map[string]any, []string, []error) {
	var p legacyProfile
	entry, err := readConversionYAML(path, &p)
	if err != nil {
		return "", "", nil, nil, []error{err}
	}
	var problems []error
	var notes []string
	// Fold advanced values as the old reader did, so every decision below
	// sees the effective field; nestAdvancedKeys keeps that precedence.
	nested := p.Spec.Advanced
	if _, err := p.Spec.FoldAdvanced(); err != nil {
		problems = append(problems, err)
	}
	// The entry key is the lowercased job name; an entry name: keeps the exact
	// job name, so learned memory and status history carry over.
	key := strings.ToLower(p.Name)
	if !ValidName(key) {
		problems = append(problems, errors.New("profile name must be a valid entry name once lowercased; no filename-derived name is guessed"))
	}
	if p.Project == "" || len(p.Run.Command) == 0 || p.Run.Command[0] == "" || len(p.Check) > 0 && p.Check[0] == "" {
		problems = append(problems, errors.New("profile requires project and run.command (check, class, needs, targets and source are optional)"))
	}
	// The old profile reader supports only finite plain commands. Do not turn a
	// previously invalid profile into a different native/execution contract.
	if p.Execution != nil || len(p.Run.Sidecars) > 0 {
		problems = append(problems, errors.New("profile execution/sidecars are not representable by the old plain-command profile contract"))
	}
	modes := 0
	for _, value := range []string{p.Source.Git, p.Source.Directory, p.Source.Snapshot} {
		if value != "" {
			modes++
		}
	}
	if modes > 1 || modes == 0 && !reflect.ValueOf(p.Source).IsZero() || p.Source.Paths != nil && (len(p.Source.Paths) == 0 || p.Source.Git == "") {
		problems = append(problems, errors.New("source requires exactly one of git, directory or snapshot; paths require git"))
	}
	// Profiles under .mycelium/profiles resolve from their containing project;
	// other explicit profile paths already resolve from the invocation root.
	abs, _ := filepath.Abs(path)
	oldRoot := root
	if filepath.Base(filepath.Dir(abs)) == "profiles" && filepath.Base(filepath.Dir(filepath.Dir(abs))) == ".mycelium" {
		oldRoot = filepath.Dir(filepath.Dir(filepath.Dir(abs)))
	}
	if oldRoot != root {
		if p.Source.Git != "" {
			problems = append(problems, errors.New("Git profile belongs to a different root; invoke conversion from that project to preserve its source"))
		}
		relocate := func(m map[string]any, field string) {
			if value, ok := m[field].(string); ok && value != "" && !filepath.IsAbs(value) {
				m[field], _ = filepath.Rel(root, filepath.Join(oldRoot, value))
			}
		}
		if source, ok := entry["source"].(map[string]any); ok {
			relocate(source, "directory")
			relocate(source, "snapshot")
		}
		// An inline lock is read from the project root, like inputs.
		if environment, ok := entry["environment"].(map[string]any); ok {
			relocate(environment, "lock_file")
		}
		if inputs, ok := entry["inputs"].(map[string]any); ok {
			for name := range inputs {
				relocate(inputs, name)
			}
		}
		if shared, ok := entry["shared_inputs"].(map[string]any); ok {
			for _, input := range shared {
				if input, ok := input.(map[string]any); ok {
					relocate(input, "local")
				}
			}
		}
	}
	delete(entry, "project")
	delete(entry, "check")
	if key == p.Name {
		delete(entry, "name") // The entry key is the job name.
	}
	if len(p.Check) > 0 {
		entry["checks"] = map[string]any{"result": p.Check}
	}
	if p.Class == "experiment" && p.Priority == "" {
		delete(entry, "class")
	}
	if _, ok := entry["needs"]; ok && reflect.DeepEqual(p.Needs, DefaultNeeds()) {
		delete(entry, "needs")
	}
	if reflect.DeepEqual(p.Source, jobfiles.Source{Git: "HEAD"}) {
		delete(entry, "source")
	} else if modes == 0 {
		notes = append(notes, "no source -> git HEAD (adapter default)")
	}
	nestAdvancedKeys(entry, nested)
	if err := validateConvertedEntry(entry); err != nil {
		problems = append(problems, err)
	}
	if IsProduction(p.Spec) && len(p.Targets) == 0 && !myce.WantsCommandDiscovery(p.Spec) {
		problems = append(problems, errors.New(ProductionTargetsRequired))
	}
	return key, p.Project, entry, notes, problems
}

// legacyExtensionFile is the retired extension.yaml grammar, read only to
// convert it. Delete it with the converter's --extension source next release.
type legacyExtensionFile struct {
	RequirementReasons map[string]string                    `yaml:"requirement_reasons,omitempty"`
	Isolation          string                               `yaml:"isolation,omitempty"`
	Reason             string                               `yaml:"reason,omitempty"`
	Outputs            []string                             `yaml:"outputs,omitempty"`
	Assets             myce.FileManifest                    `yaml:"assets,omitempty"`
	DefaultClass       string                               `yaml:"default_class,omitempty"`
	Variants           []legacyExtensionVariant             `yaml:"variants,omitempty"`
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
	Baselines          map[string]legacyBaseline            `yaml:"baselines,omitempty"`
	PlatformBaselines  map[string]map[string]legacyBaseline `yaml:"platform_baselines,omitempty"`
	Notes              string                               `yaml:"notes,omitempty"`
}

type legacyExtensionVariant struct {
	Quality      any                               `yaml:"quality,omitempty"`
	References   map[string]myce.WorkReference     `yaml:"references,omitempty"`
	Target       myce.ExecutionTarget              `yaml:"target"`
	Environments map[string]myce.EnvironmentRecipe `yaml:"environments,omitempty"`
	Needs        myce.ResourceNeeds                `yaml:"needs"`
	Execution    myce.ExecutionSpec                `yaml:"execution"`
	Setup        []string                          `yaml:"setup,omitempty"`
	Check        []string                          `yaml:"check,omitempty"`
	Baselines    map[string]legacyBaseline         `yaml:"baselines,omitempty"`
}

type legacyBaseline struct {
	Input     string  `yaml:"input"`
	Output    string  `yaml:"output"`
	Measure   string  `yaml:"measure"`
	Absolute  float64 `yaml:"absolute,omitempty"`
	Relative  float64 `yaml:"relative,omitempty"`
	Native    string  `yaml:"native"`
	Variation string  `yaml:"variation"`
}

// convertAdapterExtension writes the entry an extension folder describes. The
// entry key is the extension's name, so its work identity (extension:NAME),
// and the production approvals keyed by it, stay the same.
func convertAdapterExtension(root, folder string, targets []myce.ExecutionTarget, used map[myce.ExecutionTarget]bool) (string, map[string]any, []error) {
	var e legacyExtensionFile
	entry, err := readConversionYAML(filepath.Join(folder, "extension.yaml"), &e)
	if err != nil {
		return "", nil, []error{err}
	}
	var problems []error
	if !ValidName(e.Name) {
		problems = append(problems, errors.New("extension name must be a valid entry name"))
	}
	if len(e.Assets) > 0 {
		problems = append(problems, errors.New("assets are retired; declare those files as entry inputs, then convert"))
	}
	problems = append(problems, missingConversionBytes(folder, e)...)
	abs, err := filepath.Abs(folder)
	if err != nil {
		problems = append(problems, err)
	}
	directory, err := filepath.Rel(root, abs)
	if err != nil {
		problems = append(problems, err)
	}
	entry["source"] = map[string]any{"directory": filepath.ToSlash(directory)}
	if class, ok := entry["default_class"]; ok {
		entry["class"] = class
	}
	if _, ok := entry["outputs"]; ok {
		outputs := map[string]string{}
		for _, name := range e.Outputs {
			outputs[name] = "results" // Existing extension output-list convention.
		}
		entry["outputs"] = outputs
	}
	work := "extension:" + e.Name
	variant := func(target myce.ExecutionTarget, needs, execution any, setup []string, references map[string]myce.WorkReference) map[string]any {
		v := map[string]any{"target": target, "needs": needs, "execution": execution}
		if len(setup) > 0 {
			v["setup"] = expandAll(setup, legacySource)
		}
		if ref, ok := references[work]; ok {
			v["reference"] = ref
		}
		return v
	}
	var variants []any
	if len(e.Variants) > 0 {
		authored, _ := entry["variants"].([]any)
		for i, lv := range e.Variants {
			v := variant(lv.Target, authored[i].(map[string]any)["needs"], sourcePlaceholders(lv.Execution), lv.Setup, lv.References)
			if environments, ok := authored[i].(map[string]any)["environments"]; ok {
				v["environments"] = environments
			}
			variants = append(variants, v)
		}
	} else {
		for _, platform := range e.Platforms {
			matched := false
			for _, target := range targets {
				if target.Platform != platform {
					continue
				}
				matched, used[target] = true, true
				variants = append(variants, variant(target, map[string]any{"memory_gb": e.MemoryGB, "host_memory_gb": e.HostMemoryGB}, map[string]any{"main": map[string]any{"command": expandAll(e.Run, legacySource)}}, e.Setup, nil))
			}
			if !matched {
				problems = append(problems, fmt.Errorf("legacy platform %s has no exact OS/arch: supply --target OS/ARCH/%s for each intended alternative", platform, platform))
			}
		}
	}
	entry["variants"] = variants
	// Retired registration fields: identity, per-host qualification and kinds.
	for _, field := range []string{"name", "version", "purpose", "notes", "kinds", "program_types", "default_class", "platforms", "memory_gb", "host_memory_gb", "run", "setup", "check", "baselines", "platform_baselines", "benchmark"} {
		delete(entry, field)
	}
	nestAdvancedKeys(entry, nil)
	if err := validateConvertedEntry(entry); err != nil {
		problems = append(problems, err)
	}
	return e.Name, entry, problems
}

// Converted entries write settings with good defaults under advanced (MY-54).
// As in myce.Spec.FoldAdvanced, a set advanced value wins over the top-level
// one (a conflicting pair was already refused), and a zero one yields to it.
func nestAdvancedKeys(entry map[string]any, nested *myce.Advanced) {
	advanced, _ := entry["advanced"].(map[string]any)
	for i, key := range myce.AdvancedKeys() {
		value, ok := entry[key]
		if !ok {
			continue
		}
		delete(entry, key)
		if nested != nil && !reflect.ValueOf(*nested).Field(i).IsZero() {
			continue
		}
		if advanced == nil {
			advanced = map[string]any{}
		}
		advanced[key] = value
	}
	if advanced != nil {
		entry["advanced"] = advanced
	}
}

func validateConvertedEntry(entry map[string]any) error {
	data, err := yaml.Marshal(entry)
	if err != nil {
		return err
	}
	var converted Entry
	d := yaml.NewDecoder(bytes.NewReader(data))
	d.KnownFields(true)
	if err := d.Decode(&converted); err != nil {
		return err
	}
	if _, err := converted.FoldAdvanced(); err != nil {
		return err
	}
	if err := ValidateEntry(converted); err != nil {
		return err
	}
	_, _, err = SelectEntry(Adapter{Project: "conversion", Entries: map[string]Entry{"converted": converted}}, "converted")
	return err
}

// Check every explicit native file reference, collecting missing bytes rather
// than allowing the first missing baseline/lock to hide the rest. Command names
// and arbitrary argv are never interpreted as guessed filenames.
func missingConversionBytes(folder string, e legacyExtensionFile) []error {
	names := map[string]bool{}
	command := func(argv []string) {
		for _, value := range argv {
			// A literal extension path is an explicit reference, including spaces.
			// Do not parse shell fragments or expand dynamic placeholders.
			if name, ok := strings.CutPrefix(value, "{extension}/"); ok && !strings.ContainsAny(name, "{}") {
				names[strings.TrimSuffix(name, "/")] = true
			}
		}
	}
	baselines := func(values map[string]legacyBaseline) {
		for _, b := range values {
			names[b.Input], names[b.Output] = true, true
		}
	}
	command(e.Run)
	command(e.Setup)
	command(e.Check)
	baselines(e.Baselines)
	for _, values := range e.PlatformBaselines {
		baselines(values)
	}
	for _, v := range e.Variants {
		command(v.Setup)
		command(v.Check)
		command(v.Execution.Main.Command)
		for _, sidecar := range v.Execution.Sidecars {
			command(sidecar.Command)
		}
		baselines(v.Baselines)
		for _, recipe := range v.Environments {
			command(recipe.Build)
			for _, name := range []string{recipe.LockFile, recipe.Manifest} {
				if name != "" {
					names[name] = true
				}
			}
			switch filepath.Base(recipe.LockFile) {
			case "uv.lock", "pyproject.toml":
				names[filepath.Join(filepath.Dir(recipe.LockFile), "uv.lock")] = true
				names[filepath.Join(filepath.Dir(recipe.LockFile), "pyproject.toml")] = true
			case "pixi.lock":
				names[filepath.Join(filepath.Dir(recipe.LockFile), "pixi.toml")] = true
			}
		}
	}
	ordered := make([]string, 0, len(names))
	for name := range names {
		ordered = append(ordered, name)
	}
	slices.Sort(ordered)
	var problems []error
	for _, name := range ordered {
		if !jobfiles.PortablePath(name) {
			problems = append(problems, fmt.Errorf("native reference %q must name bundled relative bytes", name))
			continue
		}
		info, err := os.Lstat(filepath.Join(folder, name))
		if err != nil || !info.Mode().IsRegular() && !info.IsDir() {
			problems = append(problems, fmt.Errorf("missing native bytes %q (requires a bundled file or directory)", name))
		}
	}
	return problems
}
