// Package author reads the authoring files (the project adapter and batch
// job YAML) into contract.Spec, freezes the committed source, and derives
// content submission keys.
package author

import (
	"errors"
	"reflect"

	"mycelium/v7/contract"
)

type adapterFile struct {
	Schema  int              `yaml:"schema"`
	Project string           `yaml:"project"`
	Default string           `yaml:"default"`
	Entries map[string]entry `yaml:"entries"`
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
	emptySnapshot bool
	AdapterFile   string   `json:"-" yaml:"-"`
	Paths         []string `json:"paths,omitempty" yaml:"paths,omitempty"`
	Git           string   `json:"git,omitempty" yaml:"git,omitempty"`
	Directory     string   `json:"directory,omitempty" yaml:"directory,omitempty"`
	Snapshot      string   `json:"snapshot,omitempty" yaml:"snapshot,omitempty"`
}

// foldAuthored validates worker data before preview or submission can read inputs.
func foldAuthored(s *contract.Spec) error {
	if err := s.FoldAdvanced(nil); err != nil {
		return err
	}
	return contract.ValidateWorkerData(s.WorkerData)
}

func zero(v any) bool { return reflect.ValueOf(v).IsZero() }

var errOneDocument = errors.New("expected one YAML document")
