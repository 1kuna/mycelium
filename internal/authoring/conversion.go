package authoring

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"mycelium/internal/bytestore"
	"mycelium/internal/myce"

	"gopkg.in/yaml.v3"
)

type ConversionOptions struct {
	Root, Project, Default, Output string
	Extensions                     []string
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

// ConvertAdapter plans a conversion of explicitly named extension folders.
func ConvertAdapter(ctx context.Context, options ConversionOptions) (Conversion, error) {
	root, output := filepath.Clean(options.Root), options.Output
	project, def := options.Project, options.Default
	sources, targets := slices.Clone(options.Extensions), slices.Clone(options.Targets)
	// Sort both sources and supplied legacy alternatives so flag order cannot
	// change the reviewed output or which errors are reported first.
	slices.Sort(sources)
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
		name, entry, sourceErrors := convertAdapterExtension(root, source, targets, usedTargets)
		for _, err := range sourceErrors {
			problems = append(problems, fmt.Errorf("extension %s: %w", source, err))
		}
		if name == "" {
			continue
		}
		if previous, exists := owners[name]; exists {
			problems = append(problems, fmt.Errorf("conflicting entry name %q: %s and %s", name, previous, source))
		}
		owners[name], entries[name] = source, entry
		report = append(report, fmt.Sprintf("extension %s -> entry %s: directory source; default_class -> class; outputs -> filename: results; check -> checks.qualification; complete native recipes preserved. Caller: %s --entry %s with explicit caller inputs. Frozen bundle identity changes: fresh native qualification required; no reports migrated.", source, name, caller, name))
	}
	for _, target := range targets {
		if !usedTargets[target] {
			problems = append(problems, fmt.Errorf("--target %s/%s/%s matches no legacy source platform", target.OS, target.Arch, target.Platform))
		}
	}
	if project == "" {
		problems = append(problems, errors.New("extension conversion requires --project NAME"))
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

func convertAdapterExtension(root, folder string, targets []myce.ExecutionTarget, used map[myce.ExecutionTarget]bool) (string, map[string]any, []error) {
	var e myce.Extension
	entry, err := readConversionYAML(filepath.Join(folder, "extension.yaml"), &e)
	if err != nil {
		return "", nil, []error{err}
	}
	var problems []error
	if _, err := myce.ReadExtension(folder); err != nil {
		problems = append(problems, err)
	}
	// ReadExtension validates the frozen schema/closure but normalizes and
	// snapshots environments. Keep its returned values out of authored YAML.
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
	delete(entry, "default_class")
	if _, ok := entry["outputs"]; ok {
		outputs := map[string]string{}
		for _, name := range e.Outputs {
			outputs[name] = "results" // Existing extension output-list convention.
		}
		entry["outputs"] = outputs
	}
	if len(e.Variants) > 0 {
		for _, value := range entry["variants"].([]any) {
			v := value.(map[string]any)
			if check, ok := v["check"]; ok {
				v["checks"] = map[string]any{"qualification": check}
				delete(v, "check")
			}
		}
		// These may be explicitly empty in serialized composed author files.
		// ReadExtension rejects nonempty legacy fields mixed with variants.
		for _, field := range []string{"platforms", "memory_gb", "host_memory_gb", "run", "setup", "check", "baselines", "platform_baselines", "benchmark"} {
			delete(entry, field)
		}
	} else {
		var variants []any
		for _, platform := range e.Platforms {
			matched := false
			for _, target := range targets {
				if target.Platform != platform {
					continue
				}
				matched, used[target] = true, true
				v := map[string]any{"target": target, "needs": map[string]any{"memory_gb": e.MemoryGB, "host_memory_gb": e.HostMemoryGB}, "execution": map[string]any{"main": map[string]any{"command": e.Run}}}
				for _, field := range []string{"setup", "check", "baselines"} {
					if value, ok := entry[field]; ok {
						v[field] = value
					}
				}
				if check, ok := v["check"]; ok {
					v["checks"] = map[string]any{"qualification": check}
					delete(v, "check")
				}
				if len(e.PlatformBaselines) > 0 {
					if baselines, ok := e.PlatformBaselines[platform]; ok {
						v["baselines"] = baselines
					}
				}
				variants = append(variants, v)
			}
			if !matched {
				problems = append(problems, fmt.Errorf("legacy platform %s has no exact OS/arch: supply --target OS/ARCH/%s for each intended alternative", platform, platform))
			}
		}
		entry["variants"] = variants
		for _, field := range []string{"platforms", "memory_gb", "host_memory_gb", "run", "setup", "check", "baselines", "platform_baselines", "benchmark"} {
			delete(entry, field)
		}
	}
	nestAdvancedKeys(entry)
	if err := validateConvertedEntry(entry); err != nil {
		problems = append(problems, err)
	}
	return e.Name, entry, problems
}

// Converted entries write settings with good defaults under advanced (MY-54).
func nestAdvancedKeys(entry map[string]any) {
	advanced, _ := entry["advanced"].(map[string]any)
	for _, key := range myce.AdvancedKeys() {
		value, ok := entry[key]
		if !ok {
			continue
		}
		delete(entry, key)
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
func missingConversionBytes(folder string, e myce.Extension) []error {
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
	baselines := func(values map[string]myce.ExtensionBaseline) {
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
		if !bytestore.PortablePath(name) {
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
