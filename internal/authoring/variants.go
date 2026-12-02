package authoring

import (
	"archive/tar"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"path"
	"slices"
	"strings"
	"sync"

	"mycelium/internal/myce"
)

var retiredNoted sync.Map

// lowerEntryVariants turns an entry's variants, or a flat native recipe (targets
// with environments or setup), into the job's variants. A plain command entry
// returns none.
func lowerEntryVariants(name string, e Entry) ([]myce.Variant, error) {
	noteRetiredFields(name, e)
	variants := e.Variants
	flat := len(e.Environments) > 0 || len(e.Setup) > 0 || e.Reference != nil || len(e.Checks.Qualification) > 0 || e.Baselines != nil || len(e.References) > 0
	if len(variants) == 0 && !flat {
		return nil, nil
	}
	if len(variants) == 0 {
		execution := e.Execution
		if execution == nil {
			execution = &myce.ExecutionSpec{Main: myce.ExecutionMember{Command: e.Run.Command, Env: e.Run.Env, MemoryGB: e.Run.MemoryGB}, Sidecars: e.Run.Sidecars}
		}
		if e.Environment.Key() != "" {
			return nil, errors.New("native recipes use named environments, not a flat catalog override")
		}
		if len(e.Targets) == 0 {
			return nil, errors.New("native recipes declare targets or complete variants")
		}
		for _, target := range e.Targets {
			needs := e.Needs
			if len(needs.Platform.Preferred) > 0 {
				return nil, errors.New("flat native platform preferences cannot be retained; declare complete variants with explicit targets")
			}
			if len(needs.Platform.Required) > 0 && !slices.Contains(needs.Platform.Required, target.Platform) {
				return nil, errors.New("flat native targets conflict with needs.platform requirements")
			}
			needs.Platform = myce.Platform{}
			variants = append(variants, Variant{Target: target, Needs: needs, Execution: *execution, Environments: e.Environments, Setup: e.Setup, Checks: e.Checks, Reference: e.Reference, retiredVariantFields: e.retiredVariantFields})
		}
	}
	out := make([]myce.Variant, 0, len(variants))
	for _, v := range variants {
		if len(v.Execution.Main.Command) == 0 || v.Execution.Main.Command[0] == "" {
			return nil, errors.New("variant execution.main requires application argv before result checks")
		}
		execution := sourcePlaceholders(v.Execution)
		execution.Main.Command = CheckedCommand(execution.Main.Command, v.Checks.Result)
		reference := v.Reference
		if ref, ok := v.References["extension:"+name]; ok && reference == nil {
			reference = &ref
		}
		out = append(out, myce.Variant{Target: v.Target, Environments: v.Environments, Needs: v.Needs, Execution: execution, Setup: expandAll(v.Setup, legacySource), Reference: reference})
	}
	return out, nil
}

// {extension} named the registered folder; an entry's source is {source}.
var legacySource = strings.NewReplacer("{extension}", "{source}")

func expandAll(args []string, r *strings.Replacer) []string {
	if args == nil {
		return nil
	}
	out := make([]string, len(args))
	for i, a := range args {
		out[i] = r.Replace(a)
	}
	return out
}

func sourcePlaceholders(e myce.ExecutionSpec) myce.ExecutionSpec {
	out := e
	out.Main.Command = expandAll(e.Main.Command, legacySource)
	out.Main.Workdir = legacySource.Replace(e.Main.Workdir)
	out.Main.Env = replaceValues(e.Main.Env)
	out.Sidecars = nil
	for _, side := range e.Sidecars {
		side.Command = expandAll(side.Command, legacySource)
		side.Env = replaceValues(side.Env)
		out.Sidecars = append(out.Sidecars, side)
	}
	return out
}

func replaceValues(m map[string]string) map[string]string {
	if m == nil {
		return nil
	}
	out := make(map[string]string, len(m))
	for k, v := range m {
		out[k] = legacySource.Replace(v)
	}
	return out
}

func noteRetiredFields(name string, e Entry) {
	var retired []string
	add := func(field string, present bool) {
		if present && !slices.Contains(retired, field) {
			retired = append(retired, field)
		}
	}
	fields := func(v retiredVariantFields, checks Checks) {
		add("baselines", v.Baselines != nil)
		add("quality", v.Quality != nil)
		add("references", len(v.References) > 0)
		add("checks.qualification", len(checks.Qualification) > 0)
	}
	fields(e.retiredVariantFields, e.Checks)
	for _, v := range e.Variants {
		fields(v.retiredVariantFields, v.Checks)
	}
	add("version", e.Version != "")
	add("purpose", e.Purpose != "")
	add("notes", e.Notes != "")
	add("kinds", len(e.Kinds) > 0)
	add("program_types", len(e.ProgramTypes) > 0)
	if len(retired) == 0 {
		return
	}
	if _, seen := retiredNoted.LoadOrStore(name, true); !seen {
		fmt.Fprintf(os.Stderr, "myce: entry %s: %s retired with extensions and ignored for one release; delete them (production uses myce parity add; a variant's reference replaces references)\n", name, strings.Join(retired, ", "))
	}
}

// attachVariantLocks gives each variant environment the lock bytes the queue
// keys and builds it from, read from the entry's frozen source. Pixi
// workspaces and build hooks keep the whole source layout under extension/,
// within the 1 MiB source budget such recipes always had.
func attachVariantLocks(s *myce.Spec, read func(name string) ([]byte, bool), all func() (map[string][]byte, error)) error {
	for i := range s.Variants {
		v := &s.Variants[i]
		v.Environments = maps.Clone(v.Environments)
		for name, r := range v.Environments {
			if r.FilesRef != nil || len(r.Files) > 0 {
				continue
			}
			if !myce.SafeRelative(r.LockFile) {
				return fmt.Errorf("environment %s: lock_file must be a relative path in the entry source", name)
			}
			r.Files = map[string][]byte{}
			if r.Backend == "pixi" || len(r.Build) > 0 {
				files, err := all()
				if err != nil {
					return fmt.Errorf("environment %s: %w", name, err)
				}
				for file, b := range files {
					r.Files["extension/"+file] = b
				}
			}
			if r.Backend != "pixi" {
				names := []string{path.Base(r.LockFile)}
				if base := path.Base(r.LockFile); base == "uv.lock" || base == "pyproject.toml" {
					names = []string{"uv.lock", "pyproject.toml"}
				}
				for _, file := range names {
					b, ok := read(path.Join(path.Dir(r.LockFile), file))
					if !ok {
						return fmt.Errorf("environment %s: missing %s in the entry source", name, path.Join(path.Dir(r.LockFile), file))
					}
					r.Files[file] = b
				}
			}
			v.Environments[name] = r
		}
	}
	return nil
}

// attachVariantLocksFromArchive reads each variant environment's lock bytes
// from the entry's frozen source archive (see attachVariantLocks).
func attachVariantLocksFromArchive(s *myce.Spec, archive string) error {
	var files map[string][]byte
	load := func() error {
		if files != nil {
			return nil
		}
		f, err := os.Open(archive)
		if err != nil {
			return err
		}
		defer f.Close()
		files = map[string][]byte{}
		tr := tar.NewReader(f)
		total := 0
		for {
			h, err := tr.Next()
			if err == io.EOF {
				return nil
			}
			if err != nil {
				return err
			}
			if h.Typeflag != tar.TypeReg || h.Name == ".mycelium/adapter.yaml" {
				continue
			}
			// Lock files are small; a whole-source layout keeps the 1 MiB budget.
			if total += int(h.Size); total > 1<<20 {
				files[h.Name] = nil
				continue
			}
			b, err := io.ReadAll(io.LimitReader(tr, h.Size))
			if err != nil {
				return err
			}
			files[h.Name] = b
		}
	}
	read := func(name string) ([]byte, bool) {
		if load() != nil {
			return nil, false
		}
		b := files[name]
		return b, b != nil
	}
	all := func() (map[string][]byte, error) {
		if err := load(); err != nil {
			return nil, err
		}
		for _, b := range files {
			if b == nil {
				return nil, errors.New("a pixi or build-hook environment carries the whole source, which exceeds 1 MiB; select a smaller source with source.paths or a directory")
			}
		}
		return files, nil
	}
	return attachVariantLocks(s, read, all)
}
