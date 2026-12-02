package authoring

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"reflect"
	"regexp"
	"slices"
	"strings"

	"mycelium/internal/jobfiles"
	"mycelium/internal/myce"

	"gopkg.in/yaml.v3"
)

// Adapter recipes reuse the job contract. Only the selected entry is frozen:
// unrelated entries never become submission identity.
type Adapter struct {
	Schema  int              `yaml:"schema"`
	Project string           `yaml:"project"`
	Default string           `yaml:"default"`
	Entries map[string]Entry `yaml:"entries"`
}
type Checks struct {
	Result []string `yaml:"result,omitempty"`
	// Retired with per-host qualification (MY-69); ignored with a warning for
	// one release. Production parity replaces it.
	Qualification []string `yaml:"qualification,omitempty"`
}

// Variant is one backend's complete recipe for an entry (MY-22, MY-27).
type Variant struct {
	Target               myce.ExecutionTarget              `yaml:"target"`
	Environments         map[string]myce.EnvironmentRecipe `yaml:"environments,omitempty"`
	Needs                myce.ResourceNeeds                `yaml:"needs"`
	Execution            myce.ExecutionSpec                `yaml:"execution"`
	Setup                []string                          `yaml:"setup,omitempty"`
	Checks               Checks                            `yaml:"checks,omitempty"`
	Reference            *myce.WorkReference               `yaml:"reference,omitempty"`
	retiredVariantFields `yaml:",inline"`
}

// Retired native-registration fields, accepted and ignored with a warning for
// one release so existing adapters keep running (MY-69). Delete next release.
type retiredVariantFields struct {
	Quality    any                           `yaml:"quality,omitempty"`
	Baselines  any                           `yaml:"baselines,omitempty"`
	References map[string]myce.WorkReference `yaml:"references,omitempty"`
}
type retiredEntryFields struct {
	retiredVariantFields `yaml:",inline"`
	Version              string            `yaml:"version,omitempty"`
	Purpose              string            `yaml:"purpose,omitempty"`
	Kinds                []string          `yaml:"kinds,omitempty"`
	ProgramTypes         []string          `yaml:"program_types,omitempty"`
	Assets               myce.FileManifest `yaml:"assets,omitempty"`
	Notes                string            `yaml:"notes,omitempty"`
}

type Entry struct {
	myce.Spec   `yaml:",inline"`
	Source      jobfiles.Source `yaml:"source,omitempty"`
	Checks      Checks          `yaml:"checks,omitempty"`
	MemoryClass string          `yaml:"memory_class,omitempty"`
	Variants    []Variant       `yaml:"variants,omitempty"`
	// Plain-command pieces (#1341): see adapter_pieces.go.
	Pieces []Piece `yaml:"pieces,omitempty"`
	// A flat native recipe (targets with environments or setup) lowers to one
	// exact variant per target, using the same recipe types.
	Environments       map[string]myce.EnvironmentRecipe `yaml:"environments,omitempty"`
	Setup              []string                          `yaml:"setup,omitempty"`
	Reference          *myce.WorkReference               `yaml:"reference,omitempty"`
	retiredEntryFields `yaml:",inline"`
}

var adapterName = regexp.MustCompile(`^[a-z0-9][a-z0-9._-]{0,63}$`)

func DecodeAdapter(data []byte) (Adapter, error) {
	var a Adapter
	if len(data) > 1<<20 {
		return a, errors.New("adapter exceeds 1 MiB")
	}
	d := yaml.NewDecoder(bytes.NewReader(data))
	d.KnownFields(true)
	if err := d.Decode(&a); err != nil {
		return a, err
	}
	var extra any
	if d.Decode(&extra) != io.EOF {
		return a, errors.New("expected one YAML adapter")
	}
	if a.Schema == 0 {
		a.Schema = 1 // schema defaults to the only version.
	}
	if a.Schema != 1 || a.Project == "" || len(a.Entries) == 0 {
		return a, errors.New("declare project and entries (schema defaults to 1)")
	}
	if a.Default == "" && len(a.Entries) == 1 {
		for name := range a.Entries {
			a.Default = name // A single entry is the default.
		}
	}
	if _, ok := a.Entries[a.Default]; a.Default != "" && !ok {
		return a, errors.New("default must name an entry")
	}
	var document yaml.Node
	if err := yaml.Unmarshal(data, &document); err != nil {
		return a, err
	}
	var entriesNode *yaml.Node
	for i := 0; i < len(document.Content[0].Content); i += 2 {
		if document.Content[0].Content[i].Value == "entries" {
			entriesNode = document.Content[0].Content[i+1]
		}
	}
	if entriesNode != nil {
		for i := 0; i < len(entriesNode.Content); i += 2 {
			node := entriesNode.Content[i+1]
			if node.Kind == yaml.AliasNode {
				node = node.Alias
			}
			present := map[string]bool{}
			for k := 0; k < len(node.Content); k += 2 {
				present[node.Content[k].Value] = true
			}
			if present["environment"] && present["environments"] {
				return a, errors.New("choose environment or environments")
			}
			if present["variants"] {
				for _, key := range []string{"run", "execution", "needs", "targets", "environment", "environments", "setup", "checks", "baselines", "references", "reference"} {
					if present[key] {
						return a, fmt.Errorf("variants cannot accompany flat %s", key)
					}
				}
			}
		}
	}
	for name, e := range a.Entries {
		if !adapterName.MatchString(name) {
			return a, fmt.Errorf("invalid entry name %q", name)
		}
		if err := FoldAdvanced("adapter entry "+name, &e.Spec); err != nil {
			return a, fmt.Errorf("entry %s: %w", name, err)
		}
		a.Entries[name] = e
		if err := ValidateEntry(e); err != nil {
			return a, fmt.Errorf("entry %s: %w", name, err)
		}
		if _, _, err := SelectEntry(a, name); err != nil {
			return a, fmt.Errorf("entry %s: %w", name, err)
		}
	}
	return a, nil
}
func ValidateEntry(e Entry) error {
	s := e.Spec
	if err := myce.ValidateNativeIsolation(s.Isolation, s.Reason); err != nil {
		return err
	}
	if len(e.Assets) > 0 {
		return errors.New("assets are retired with extensions; declare large files as inputs (docs/adapter.md#move-extensions-to-entries)")
	}
	if s.Project != "" || s.SubmissionKey != "" || s.Extension != "" || s.ExtensionDigest != "" || len(s.ExtensionCheck) > 0 || s.RequireTarget || len(s.Files) > 0 || len(s.Variants) > 0 || s.Work != "" {
		return errors.New("project belongs to the header; persisted selectors/files/keys are not author fields")
	}
	if e.MemoryClass != "" && e.MemoryClass != "per_item" {
		return errors.New("memory_class must be per_item or omitted")
	}
	if s.Run.AsksForDocker() {
		return myce.ErrDockerRetired
	}
	if s.Run.Workdir != "" {
		return errors.New("source entries use an isolated attempt directory and native commands")
	}
	if len(e.Variants) > 0 {
		if !reflect.ValueOf(s.Run).IsZero() || s.Execution != nil || !reflect.ValueOf(s.Needs).IsZero() || len(s.Targets) > 0 || !reflect.ValueOf(s.Environment).IsZero() || len(e.Environments) > 0 || len(e.Setup) > 0 || len(e.Checks.Result)+len(e.Checks.Qualification)+len(e.References) > 0 || e.Baselines != nil || e.Reference != nil {
			return errors.New("variants are complete recipes; flat recipe fields cannot accompany variants")
		}
	} else {
		if (len(s.Run.Command) > 0) == (s.Execution != nil) {
			return errors.New("declare exactly one of run or execution")
		}
		command := s.Run.Command
		if s.Execution != nil {
			command = s.Execution.Main.Command
		}
		if len(command) == 0 || command[0] == "" {
			return errors.New("declare application argv before result checks or appended arguments")
		}
		if len(s.Targets) == 0 && !myce.WantsCommandDiscovery(s) && IsProduction(s) {
			return errors.New(ProductionTargetsRequired)
		}
	}
	if !reflect.ValueOf(s.Environment).IsZero() && len(e.Environments) > 0 {
		return errors.New("choose environment or environments")
	}
	if s.Environment.Name != "" && s.Environment.LockFile != "" {
		return errors.New("environment requires name or lock_file, not both")
	}
	if s.After != nil && s.FanOut != nil && s.After.Piece != "" {
		return errors.New("fan_out consumers require the whole parent (omit after.piece)")
	}
	if s.After != nil && len(e.Checks.Result) > 0 {
		return errors.New("unsupported after/check/program combination (#180)")
	}
	if s.After != nil {
		for _, v := range e.Variants {
			if len(v.Checks.Result) > 0 {
				return errors.New("unsupported after/check combination in variant (#180)")
			}
		}
	}
	if s.Kind != "" || len(s.Program) > 0 {
		return errors.New("kind/program selectors are retired with extensions; name the entry instead")
	}
	for dest, local := range s.Inputs {
		if !jobfiles.SourceInputName(dest) || local == "" {
			return errors.New("inputs require clean destination names and local paths")
		}
	}
	for dest, prefix := range s.Outputs {
		if !myce.ValidOutputDeclaration(dest) || !jobfiles.PortablePath(prefix) {
			return errors.New("outputs require clean relative names and prefixes")
		}
	}
	return nil
}
func SelectEntry(a Adapter, name string, platform ...string) (SelectedEntry, []byte, error) {
	if name == "" {
		name = a.Default
	}
	if name == "" {
		return SelectedEntry{}, nil, errors.New("this adapter has several entries and no default; name one with --entry")
	}
	e, ok := a.Entries[name]
	if !ok {
		return SelectedEntry{}, nil, errors.New("entry does not exist")
	}
	if len(e.Variants) == 0 && reflect.ValueOf(e.Needs).IsZero() {
		e.Needs = DefaultNeeds()
	}
	p := SelectedEntry{Spec: e.Spec, Source: e.Source, Check: e.Checks.Result, MemoryClass: e.MemoryClass}
	p.Project = a.Project
	if p.Name == "" {
		p.Name = name
	}
	if p.Class == "" && p.Priority == "" {
		p.Class = "experiment"
	}
	if reflect.ValueOf(p.Source).IsZero() {
		p.Source.Git = "HEAD"
	}
	if variants, err := lowerEntryVariants(name, e); err != nil {
		return p, nil, err
	} else if len(variants) > 0 {
		p.Variants, p.Work = variants, name
		p.Execution = nil
		p.Run = myce.RunSpec{}
		p.Needs = myce.ResourceNeeds{}
		p.Environment = myce.Environment{}
		p.Targets = nil
		p.Check = nil
	} else if n := &p.Needs; reflect.ValueOf(n.Platform).IsZero() && n.GPU == nil && n.Model == "" && n.MinDeviceMemoryGB == 0 {
		n.Platform = DefaultNeeds().Platform
	}
	if err := lowerAdapterPieces(&p, e.Pieces); err != nil {
		return p, nil, err
	}
	if len(platform) > 0 {
		if err := narrowEntryPlatform(&p, platform[0]); err != nil {
			return p, nil, err
		}
	}
	// Canonical selected source authoring is separate from its frozen bytes.
	b, err := yaml.Marshal(struct {
		Project string `yaml:"project"`
		Name    string `yaml:"entry"`
		Value   Entry  `yaml:"value"`
	}{a.Project, name, e})
	if err == nil && len(platform) > 0 {
		b, err = yaml.Marshal(struct {
			Entry    string `yaml:"entry"`
			Platform string `yaml:"platform"`
		}{string(b), platform[0]})
	}
	return p, b, err
}

const ProductionTargetsRequired = "production entries declare explicit targets (MY-19 parity); only non-production entries may omit them"

func IsProduction(s myce.Spec) bool { return s.Class == "production" || s.Priority == "production" }

// An entry without needs is a CPU command whose resource sizes the queue learns.
func DefaultNeeds() myce.ResourceNeeds {
	return myce.ResourceNeeds{Platform: myce.Platform{Required: []string{"cpu"}}}
}

// Check argv occupies fixed positional parameters; the main argv and later CLI
// arguments stay separate shell parameters, including quotes and metacharacters.
func CheckedCommand(command, check []string) []string {
	if len(check) == 0 || len(command) == 0 || command[0] == "" {
		return slices.Clone(command)
	}
	var script strings.Builder
	for i := range check {
		fmt.Fprintf(&script, "myce_check_%d=$1; shift\n", i)
	}
	// Keep the wrapper alive until the foreground command finishes its stop
	// handler. The worker signals the payload too; forwarding here would send
	// TERM twice on whole-session stops and could interrupt a checkpoint save.
	script.WriteString("trap ':' TERM\n\"$@\"\n")
	for i := range check {
		if i > 0 {
			script.WriteByte(' ')
		}
		fmt.Fprintf(&script, "\"$myce_check_%d\"", i)
	}
	argv := []string{"sh", "-ec", script.String(), "myce-result"}
	return append(append(argv, check...), command...)
}

func ValidName(name string) bool { return adapterName.MatchString(name) }

func shellQuote(s string) string { return "'" + strings.ReplaceAll(s, "'", "'\\''") + "'" }
