// Package author reads the authoring files (the project adapter and batch
// job YAML) into contract.Spec. For project commands and entries it freezes
// the selected source, such as the working tree or a Git revision, and
// derives content submission keys.
package author

import (
	"errors"
	"fmt"
	"reflect"

	"gopkg.in/yaml.v3"

	"mycelium/v7/contract"
)

type adapterFile struct {
	Schema  int              `yaml:"schema"`
	Project string           `yaml:"project"`
	Default string           `yaml:"default"`
	Entries map[string]entry `yaml:"entries"`

	TrackedOnly bool `yaml:"tracked_only,omitempty"`
}

type entry struct {
	contract.Spec `yaml:",inline"`
	Source        source                `yaml:"source,omitempty"`
	Checks        entryChecks           `yaml:"checks,omitempty"`
	MemoryClass   string                `yaml:"memory_class,omitempty"`
	Variants      []variant             `yaml:"variants,omitempty"`
	Version       string                `yaml:"version,omitempty"`
	Purpose       string                `yaml:"purpose,omitempty"`
	Assets        contract.FileManifest `yaml:"assets,omitempty"`
	GitHubStatus  string                `yaml:"github_status,omitempty"`
	Notes         string                `yaml:"notes,omitempty"`
	Pieces        []piece               `yaml:"pieces,omitempty"`
	pythonDefault bool
}

type entryChecks struct {
	Result []string `yaml:"result,omitempty"`
}

type checks struct {
	Result        []string `yaml:"result,omitempty"`
	Qualification []string `yaml:"qualification,omitempty"`
}

type variant struct {
	Quality      map[string]map[string]contract.QualityMeasurement `yaml:"quality,omitempty"`
	Target       contract.ExecutionTarget                          `yaml:"target"`
	Environments map[string]contract.EnvironmentRecipe             `yaml:"environments,omitempty"`
	Needs        contract.ResourceNeeds                            `yaml:"needs"`
	Execution    contract.ExecutionSpec                            `yaml:"execution"`
	Setup        []string                                          `yaml:"setup,omitempty"`
	Checks       checks                                            `yaml:"checks,omitempty"`
	Baselines    map[string]contract.ExtensionBaseline             `yaml:"baselines,omitempty"`
	References   map[string]contract.WorkReference                 `yaml:"references,omitempty"`
}

type piece struct {
	Key    string            `yaml:"key"`
	Args   []string          `yaml:"args,omitempty"`
	Inputs map[string]string `yaml:"inputs,omitempty"`
}

type source struct {
	trackedOnly   bool
	emptySnapshot bool
	AdapterFile   string   `json:"-" yaml:"-"`
	Paths         []string `json:"paths,omitempty" yaml:"paths,omitempty"`
	Git           string   `json:"git,omitempty" yaml:"git,omitempty"`
	Directory     string   `json:"directory,omitempty" yaml:"directory,omitempty"`
	Snapshot      string   `json:"snapshot,omitempty" yaml:"snapshot,omitempty"`
}

// authoredFields checks the few places where the input grammar is narrower
// than the queue type. The strict decode checks every other field and type.
// Follow stage jobs, where the same rules apply. Pipeline task file references
// and registered extension manifests already use the queue's full FileRef.
type authoredFields struct {
	Files  authoredManifest `yaml:"files"`
	Assets authoredManifest `yaml:"assets"`
	Shared map[string]struct {
		Manifest authoredManifest `yaml:"manifest"`
	} `yaml:"shared_inputs"`
	Pipeline *struct {
		Stages []struct {
			Job authoredFields `yaml:"job"`
		} `yaml:"stages"`
	} `yaml:"pipeline"`
}

type authoredManifest struct{}

func (*authoredManifest) UnmarshalYAML(n *yaml.Node) error {
	var files map[string]map[string]yaml.Node
	if err := n.Decode(&files); err != nil {
		return err
	}
	for name, ref := range files {
		if field, ok := ref["executable"]; ok {
			return fmt.Errorf("line %d: field executable is not allowed in the file manifest for %q", field.Line, name)
		}
	}
	return nil
}

func production(s contract.Spec) bool { return s.Class == "production" || s.Priority == "production" }

// submittedJob preserves the empty values used when the authoring grammar
// was lowered to a queued job. The key still sees the authored values.
func submittedJob(s *contract.Spec) {
	s.Targets = nilIfEmpty(s.Targets)
	s.Run.Sidecars = nilIfEmpty(s.Run.Sidecars)
	s.KeepOnFailure = nilIfEmpty(s.KeepOnFailure)
	if s.Execution != nil {
		e := *s.Execution
		e.Sidecars = nilIfEmpty(e.Sidecars)
		s.Execution = &e
	}
	if s.Diagnostics != nil {
		s.Diagnostics = &contract.Diagnostics{Reports: nilIfEmpty(s.Diagnostics.Reports)}
	}
	if s.FanOut != nil {
		f := *s.FanOut
		f.Pieces = nilIfEmpty(f.Pieces)
		s.FanOut = &f
	}
	if s.ResumeCompatibility != nil {
		r := *s.ResumeCompatibility
		r.Targets = nilIfEmpty(r.Targets)
		s.ResumeCompatibility = &r
	}
}

func nilIfEmpty[S ~[]E, E any](s S) S {
	if len(s) == 0 {
		return nil
	}
	return s
}

func zero(v any) bool { return reflect.ValueOf(v).IsZero() }

var errOneDocument = errors.New("expected one YAML document")
