package contract

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"slices"
	"strings"
)

// Target selection already scopes the evidence. Changing a first-run
// sizing hint must not hide a measured peak from admission or preflight.
func (s Spec) recipeFields() (RunSpec, *ExecutionSpec, Environment) {
	run, execution := s.Run, s.Execution
	if execution != nil {
		run = RunSpec{}
		exec := *execution
		exec.Main.MemoryGB = 0
		exec.Sidecars = memorySidecars(exec.Sidecars)
		execution = &exec
	}
	run.MemoryGB = 0
	run.Sidecars = memorySidecars(run.Sidecars)
	environment := s.Environment
	environment.Platforms = nil
	return run, execution, environment
}

// SiblingRecipe identifies the execution recipe shared across siblings
// (command, environment, extension, sidecars, models, memory limit and
// isolation) while leaving out per-piece inputs, upstream files and piece
// arguments. Changing the command or environment produces a new sibling key.
func (s Spec) SiblingRecipe() WorkKey {
	if len(s.Reference) != 0 {
		return s.ComparisonWork()
	}
	if s.ExtensionDigest != "" && len(s.ExtensionCheck) > 0 {
		// A check measures the check, not the extension's work.
		return WorkKey("extension-check:" + s.ExtensionDigest)
	}
	run, execution, environment := s.recipeFields()
	source := FileManifest{}
	if snapshot, ok := s.Files[".myce-source.tar"]; ok {
		source[".myce-source.tar"] = snapshot
	}
	command := run.Command
	if execution != nil {
		command = execution.Main.Command
	}
	for _, arg := range command {
		if file, ok := s.Files[strings.TrimPrefix(arg, "./")]; ok {
			source[arg] = file
		}
	}
	data, _ := json.Marshal(struct {
		Project     string
		Run         RunSpec
		Execution   *ExecutionSpec
		Environment Environment
		Extension   string
		Args        []string
		Models      map[string]ModelSnapshot
		MemoryLimit *float64
		Isolation   string
		Source      FileManifest
	}{s.Project, run, execution, environment, s.ExtensionDigest, s.Args, s.ModelSnapshots, s.MemoryLimitGB, s.Isolation, source})
	sum := sha256.Sum256(data)
	return WorkKey("sibling:" + hex.EncodeToString(sum[:]))
}

// ProgramRecipe identifies a kind of work: the sibling recipe without what its
// options are set to and what it is given to read. What one job shows about
// running this code on another GPU speaks for the rest of its kind. A command
// whose program can't be told from its values is a kind of its own.
func (s Spec) ProgramRecipe() WorkKey {
	if len(s.Reference) != 0 || len(s.ExtensionCheck) > 0 {
		return s.SiblingRecipe()
	}
	command := s.Run.Command
	if s.Execution != nil {
		command = s.Execution.Main.Command
	}
	program := slices.IndexFunc(command, func(arg string) bool {
		return !strings.HasPrefix(arg, "-") && !strings.ContainsAny(arg, " \n;") && (strings.HasSuffix(arg, ".py") || strings.HasSuffix(arg, ".sh"))
	})
	if module := slices.Index(command, "-m") + 1; module > 0 && module < len(command) && (program < 0 || module < program) {
		program = module
	}
	if program < 0 && s.ExtensionDigest == "" {
		return s.SiblingRecipe()
	}
	if program >= 0 {
		command = append(slices.Clone(command[:program+1]), optionNames(command[program+1:])...)
	}
	if s.Execution != nil {
		execution := *s.Execution
		execution.Main.Command, s.Execution = command, &execution
	} else {
		s.Run.Command = command
	}
	s.Args, s.MemoryLimitGB = optionNames(s.Args), nil
	return s.SiblingRecipe()
}

// optionNames keeps which options are given, in no order: they choose the code
// that runs far more than their values do.
func optionNames(args []string) []string {
	var names []string
	for _, arg := range args {
		name, _, _ := strings.Cut(arg, "=")
		if rest := strings.TrimLeft(name, "-"); rest != name && rest != "" && !strings.ContainsAny(rest[:1], ".0123456789") {
			names = append(names, name)
		}
	}
	slices.Sort(names)
	return slices.Compact(names)
}

// MemoryRecipe identifies the actual execution and frozen inputs of a job
// or piece. Scheduling metadata and first-run size hints leave it unchanged.
func (s Spec) MemoryRecipe() WorkKey {
	run, execution, environment := s.recipeFields()
	return recipeKey(struct {
		Project      string
		Run          RunSpec
		Execution    *ExecutionSpec
		Environment  Environment
		Extension    string
		Checking     bool
		Args         []string
		Files        FileManifest
		SharedInputs map[string]SharedInput
		Models       map[string]ModelSnapshot
		MemoryLimit  *float64
		Isolation    string
	}{s.Project, run, execution, environment, s.ExtensionDigest, len(s.ExtensionCheck) > 0,
		s.Args, s.Files, s.SharedInputs, s.ModelSnapshots, s.MemoryLimitGB, s.Isolation})
}

func memorySidecars(sidecars []Sidecar) []Sidecar {
	sidecars = slices.Clone(sidecars)
	for i := range sidecars {
		sidecars[i].MemoryGB = 0
	}
	return sidecars
}

func recipeKey(recipe any) WorkKey {
	data, _ := json.Marshal(recipe)
	sum := sha256.Sum256(data)
	return WorkKey("recipe:" + hex.EncodeToString(sum[:]))
}

// WithDependencies binds a memory observation to its staged upstream files.
func (k WorkKey) WithDependencies(files FileManifest) WorkKey {
	if len(files) == 0 {
		return k
	}
	return recipeKey([]string{string(k), ManifestID(files)})
}
