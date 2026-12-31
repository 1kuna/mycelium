package contract

import (
	"cmp"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"regexp"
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

// ProgramRecipe identifies a kind of work: the sibling recipe without plain
// numbers, such as a seed, and without which data files it reads. What one job
// shows about running this code on another GPU speaks for the rest of its
// kind, so anything that can choose other code or another model stays part of
// it: words, the values of options, settings files and precisions. A command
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
	settings := s.settings()
	if program >= 0 {
		command = append(slices.Clone(command[:program+1]), s.choices(command[program+1:])...)
	}
	if s.Execution != nil {
		execution := *s.Execution
		execution.Main.Command, s.Execution = command, &execution
	} else {
		s.Run.Command = command
	}
	s.Args, s.MemoryLimitGB = s.choices(s.Args), nil
	return s.SiblingRecipe() + WorkKey(settings)
}

// PieceProgram is the kind of one piece of a fan-out, from its parent's kind,
// the arguments the piece adds and the files only it gets. Those can choose
// other code than the other pieces run.
func (s Spec) PieceProgram(parent WorkKey, args []string, own FileManifest) WorkKey {
	chosen, settings := s.choices(args), Spec{Files: own}.settings()
	if settings == "" && !slices.ContainsFunc(chosen, func(c string) bool { return c != aNumber && c != aFile }) {
		return parent
	}
	data, _ := json.Marshal(chosen)
	sum := sha256.Sum256(append(data, settings...))
	return parent + WorkKey(":"+hex.EncodeToString(sum[:8]))
}

const aNumber, aFile = "\x00number", "\x00file"

// Files that set what a program does, rather than what it works on. JSON is
// both, so its name or its option has to say so.
var (
	settingsFile = regexp.MustCompile(`(?i)(\.(ya?ml|toml|ini|cfg|conf|env|py|sh)|(conf|setting|param|option|args)[^/]*\.json)$`)
	settingsFlag = regexp.MustCompile(`(?i)(conf|setting|param|option|args)`)
)

// settings identifies the settings files a job was sent, or is empty.
func (s Spec) settings() string {
	var out []string
	for name, ref := range s.Files {
		if !SourcePart(name) && !strings.HasPrefix(name, PiecePrefix) && settingsFile.MatchString(name) {
			out = append(out, name+"\x00"+ref.SHA256)
		}
	}
	if len(out) == 0 {
		return ""
	}
	slices.Sort(out)
	sum := sha256.Sum256([]byte(strings.Join(out, "\x00")))
	return ":" + hex.EncodeToString(sum[:8])
}

var (
	plainNumber = regexp.MustCompile(`^[-+]?(\d+\.?\d*|\.\d+)([eE][-+]?\d+)?$`)
	// A number after one of these picks a format, and with it other code.
	precision = regexp.MustCompile(`(?i)(^|[-_.])(n?bits?|\w*precision|d?type|quant\w*)$`)
)

// choices keeps every argument that can choose what the program does. Plain
// numbers and the names of data files it was sent become placeholders.
func (s Spec) choices(args []string) []string {
	out := make([]string, len(args))
	last := ""
	for i, arg := range args {
		name, value, joined := strings.Cut(arg, "=")
		if !joined || !strings.HasPrefix(arg, "-") {
			name, value = "", arg
		}
		option := cmp.Or(name, last)
		ref := strings.TrimPrefix(value, "./")
		file, sent := s.Files[ref]
		switch {
		case plainNumber.MatchString(value) && !precision.MatchString(option):
			value = aNumber
		case sent && (settingsFile.MatchString(ref) || settingsFlag.MatchString(option)):
			value += "\x00" + file.SHA256
		case sent:
			value = aFile
		}
		if out[i] = value; name != "" {
			out[i] = name + "=" + value
		}
		last = ""
		if strings.HasPrefix(arg, "-") && !joined {
			last = arg
		}
	}
	return out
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

// InvocationRecipe identifies repeated commands across changes to their
// staged inputs and checkout. Keep arguments, environment and execution
// settings so a common launcher such as sh does not pool unrelated work.
func (s Spec) InvocationRecipe() WorkKey {
	if _, staged := s.Files[SourceBundle]; staged && s.Execution == nil {
		if command := checkoutCommand(s.Run.Command); command != nil {
			s.Run.Command = command
		}
	}
	s.Files, s.SharedInputs = nil, nil
	return s.MemoryRecipe()
}

// CheckoutMemoryRecipe identifies comparable RAM use across revisions of a
// staged checkout. Keep the full invocation and other inputs. Only the staged
// source contents and the generated checkout and cd scripts may change.
func (s Spec) CheckoutMemoryRecipe() WorkKey {
	if _, ok := s.Files[SourceBundle]; !ok || s.Project == "" || s.Project == "default" || len(s.Run.Command) == 0 ||
		s.WorkerData == WorkerDataEphemeral || s.Execution != nil || s.Extension != "" ||
		s.ExtensionDigest != "" || len(s.Reference) != 0 || s.FanOut != nil ||
		s.EffectiveClass() == "production" || s.EffectiveClass() == "interactive" {
		return ""
	}
	files := make(FileManifest)
	for name, ref := range s.Files {
		if !SourcePart(name) {
			files[name] = ref
		}
	}
	s.Files = files
	s.Run.Command = checkoutCommand(s.Run.Command)
	if s.Run.Command == nil {
		return ""
	}
	return recipeKey(struct {
		Invocation WorkKey
		Tools      []string
		Cores      int
		Network    bool
	}{s.MemoryRecipe(), s.Needs.Tools, s.Needs.CPUCores, s.Needs.Network})
}

// checkoutCommand removes the generated scripts while retaining their
// wrapper names, the working directory and the full authored invocation.
func checkoutCommand(argv []string) []string {
	out := slices.Clone(argv)
	command := out
	for len(command) > 4 && command[0] == "sh" && command[1] == "-c" {
		switch command[3] {
		case "myce-git":
			command[2] = ""
			command = command[4:]
		case "myce-cd":
			if len(command) == 5 {
				return nil
			}
			command[2] = ""
			command = command[5:]
		default:
			command = nil
		}
	}
	return out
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
