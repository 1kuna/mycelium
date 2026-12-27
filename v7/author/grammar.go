// Package author reads the authoring files (the project adapter and batch
// job YAML), lowers them to the wire contract.Spec, freezes the committed
// source, and derives content submission keys.
//
// The grammar types in this file are the authoring form exactly as r6.77
// read and wrote it. Their field order and tags are not style: the canonical
// YAML of a selected entry and the JSON of its parts are hashed into the
// content-derived submission key and the frozen extension identity, so a
// field moved here changes every consumer's keys. The keys are pinned by
// testdata recorded from r6.77 (key_test.go).
package author

import (
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strconv"
	"time"

	"gopkg.in/yaml.v3"

	"mycelium/v7/contract"
)

// spec is the authored job, in the r6.77 field order.
type spec struct {
	Reference           manifest                 `json:"reference,omitempty" yaml:"-"`
	VerifiedOnly        bool                     `json:"verified_only,omitempty" yaml:"-"`
	Pipeline            *pipelineSpec            `json:"pipeline,omitempty" yaml:"pipeline,omitempty"`
	Supersedes          string                   `json:"supersedes,omitempty" yaml:"supersedes,omitempty"`
	CheckpointPolicy    string                   `json:"checkpoint_policy,omitempty" yaml:"-"`
	AuthoringOrigin     string                   `json:"authoring_origin,omitempty" yaml:"-"`
	WallTime            string                   `json:"wall_time,omitempty" yaml:"wall_time,omitempty"`
	CheckpointGrace     string                   `json:"checkpoint_grace,omitempty" yaml:"checkpoint_grace,omitempty"`
	RequirementReasons  map[string]string        `json:"requirement_reasons,omitempty" yaml:"requirement_reasons,omitempty"`
	Isolation           string                   `json:"isolation,omitempty" yaml:"isolation,omitempty"`
	Reason              string                   `json:"reason,omitempty" yaml:"reason,omitempty"`
	SharedInputs        map[string]sharedInput   `json:"shared_inputs,omitempty" yaml:"shared_inputs,omitempty"`
	ModelSnapshots      map[string]modelSnapshot `json:"model_snapshots,omitempty" yaml:"model_snapshots,omitempty"`
	PrepareSource       bool                     `json:"prepare_source,omitempty" yaml:"-"`
	ProfileMemory       string                   `json:"profile_memory,omitempty" yaml:"-"`
	Diagnostics         *diagnostics             `json:"diagnostics,omitempty" yaml:"diagnostics,omitempty"`
	KeepOnFailure       []keepFile               `json:"keep_on_failure,omitempty" yaml:"keep_on_failure,omitempty"`
	Disk                *diskNeeds               `json:"disk,omitempty" yaml:"disk,omitempty"`
	After               *pieceDependency         `json:"after,omitempty" yaml:"after,omitempty"`
	Targets             []target                 `json:"targets,omitempty" yaml:"targets,omitempty"`
	RequireTarget       bool                     `json:"require_target,omitempty" yaml:"require_target,omitempty"`
	OnlyPlatform        bool                     `json:"only_platform,omitempty" yaml:"-"`
	FanOut              *fanOut                  `json:"fan_out,omitempty" yaml:"fan_out,omitempty"`
	Workload            *workload                `json:"workload,omitempty" yaml:"workload,omitempty"`
	SubmissionKey       string                   `json:"submission_key,omitempty" yaml:"submission_key,omitempty"`
	Files               manifest                 `json:"files,omitempty" yaml:"files,omitempty"`
	Args                []string                 `json:"args,omitempty" yaml:"args,omitempty"`
	SizeHint            sizeHint                 `json:"size_hint,omitempty" yaml:"size_hint,omitempty"`
	MemoryLimitGB       *float64                 `json:"memory_limit_gb,omitempty" yaml:"memory_limit_gb,omitempty"`
	Inputs              map[string]string        `json:"inputs,omitempty" yaml:"inputs,omitempty"`
	Outputs             map[string]string        `json:"outputs,omitempty" yaml:"outputs,omitempty"`
	Name                string                   `json:"name" yaml:"name"`
	Project             string                   `json:"project" yaml:"project"`
	Priority            string                   `json:"priority" yaml:"priority"`
	JobPriority         string                   `json:"job_priority,omitempty" yaml:"job_priority,omitempty"`
	Class               string                   `json:"class,omitempty" yaml:"class,omitempty"`
	Logs                string                   `json:"logs,omitempty" yaml:"logs,omitempty"`
	Deadline            *time.Time               `json:"deadline,omitempty" yaml:"deadline,omitempty"`
	Run                 runSpec                  `json:"run" yaml:"run"`
	Needs               needs                    `json:"needs" yaml:"needs"`
	Execution           *execution               `json:"execution,omitempty" yaml:"execution,omitempty"`
	Extension           string                   `json:"extension,omitempty" yaml:"extension,omitempty"`
	ExtensionDigest     string                   `json:"extension_digest,omitempty" yaml:"extension_digest,omitempty"`
	ExtensionCheck      json.RawMessage          `json:"extension_check,omitempty" yaml:"-"`
	Environment         environment              `json:"environment,omitempty" yaml:"environment,omitempty"`
	ExcludedMachines    []string                 `json:"excluded_machines,omitempty" yaml:"excluded_machines,omitempty"`
	AllowedMachines     []string                 `json:"allowed_machines,omitempty" yaml:"allowed_machines,omitempty"`
	StartBy             *time.Time               `json:"start_by,omitempty" yaml:"start_by,omitempty"`
	StartWindow         string                   `json:"start_window,omitempty" yaml:"start_window,omitempty"`
	GiveUpAt            *time.Time               `json:"give_up_at,omitempty" yaml:"give_up_at,omitempty"`
	ExpectedMinutes     float64                  `json:"expected_minutes,omitempty" yaml:"expected_minutes,omitempty"`
	Resumable           bool                     `json:"resumable" yaml:"resumable"`
	ResumeCompatibility *resumeCompatibility     `json:"resume_compatibility,omitempty" yaml:"resume_compatibility,omitempty"`
	Preemptible         bool                     `json:"preemptible,omitempty" yaml:"preemptible,omitempty"`
	WorkerData          string                   `json:"worker_data,omitempty" yaml:"-"`
	AllowCPUFallback    bool                     `json:"allow_cpu_fallback,omitempty" yaml:"-"`
	ExclusiveDevice     bool                     `json:"exclusive_device,omitempty" yaml:"-"`
	Advanced            *advanced                `json:"advanced,omitempty" yaml:"advanced,omitempty"`
}

// advanced is the MY-54 section. Fold moves it onto the flat fields.
type advanced struct {
	CheckpointPolicy    string               `json:"checkpoint,omitempty" yaml:"checkpoint,omitempty"`
	WorkerData          string               `json:"worker_data,omitempty" yaml:"worker_data,omitempty"`
	AllowCPUFallback    bool                 `json:"allow_cpu_fallback,omitempty" yaml:"allow_cpu_fallback,omitempty"`
	Exclusive           string               `json:"exclusive,omitempty" yaml:"exclusive,omitempty"`
	ExclusiveDevice     bool                 `json:"exclusive_device,omitempty" yaml:"exclusive_device,omitempty"`
	Resumable           bool                 `json:"resumable,omitempty" yaml:"resumable,omitempty"`
	ResumeCompatibility *resumeCompatibility `json:"resume_compatibility,omitempty" yaml:"resume_compatibility,omitempty"`
	Preemptible         bool                 `json:"preemptible,omitempty" yaml:"preemptible,omitempty"`
	Isolation           string               `json:"isolation,omitempty" yaml:"isolation,omitempty"`
	Reason              string               `json:"reason,omitempty" yaml:"reason,omitempty"`
	WallTime            string               `json:"wall_time,omitempty" yaml:"wall_time,omitempty"`
	CheckpointGrace     string               `json:"checkpoint_grace,omitempty" yaml:"checkpoint_grace,omitempty"`
	GiveUpAt            *time.Time           `json:"give_up_at,omitempty" yaml:"give_up_at,omitempty"`
	ExpectedMinutes     float64              `json:"expected_minutes,omitempty" yaml:"expected_minutes,omitempty"`
	StartBy             *time.Time           `json:"start_by,omitempty" yaml:"start_by,omitempty"`
	StartWindow         string               `json:"start_window,omitempty" yaml:"start_window,omitempty"`
	Disk                *diskNeeds           `json:"disk,omitempty" yaml:"disk,omitempty"`
	SizeHint            sizeHint             `json:"size_hint,omitempty" yaml:"size_hint,omitempty"`
	MemoryLimitGB       *float64             `json:"memory_limit_gb,omitempty" yaml:"memory_limit_gb,omitempty"`
	Pin                 *pin                 `json:"pin,omitempty" yaml:"pin,omitempty"`
	AllowedMachines     []string             `json:"allowed_machines,omitempty" yaml:"allowed_machines,omitempty"`
	ExcludedMachines    []string             `json:"excluded_machines,omitempty" yaml:"excluded_machines,omitempty"`
	RequirementReasons  map[string]string    `json:"requirement_reasons,omitempty" yaml:"requirement_reasons,omitempty"`
	RequireTarget       bool                 `json:"require_target,omitempty" yaml:"require_target,omitempty"`
	Logs                string               `json:"logs,omitempty" yaml:"logs,omitempty"`
	KeepOnFailure       []keepFile           `json:"keep_on_failure,omitempty" yaml:"keep_on_failure,omitempty"`
}

type pin struct {
	Host   string `json:"host,omitempty" yaml:"host,omitempty"`
	Device string `json:"device,omitempty" yaml:"device,omitempty"`
	Target string `json:"target,omitempty" yaml:"target,omitempty"`
	Reason string `json:"reason" yaml:"reason"`
}

type runSpec struct {
	MemoryGB float64           `json:"memory_gb,omitempty" yaml:"memory_gb,omitempty"`
	Command  []string          `json:"command" yaml:"command"`
	Workdir  string            `json:"workdir,omitempty" yaml:"workdir,omitempty"`
	Env      map[string]string `json:"env,omitempty" yaml:"env,omitempty"`
	Sidecars []sidecar         `json:"sidecars,omitempty" yaml:"sidecars,omitempty"`

	PlatformTools map[string][]string `json:"platform_tools,omitempty" yaml:"-"`
}

type sidecar struct {
	Name        string            `json:"name" yaml:"name"`
	Command     []string          `json:"command" yaml:"command"`
	Environment string            `json:"environment,omitempty" yaml:"environment,omitempty"`
	Env         map[string]string `json:"env,omitempty" yaml:"env,omitempty"`
	MemoryGB    float64           `json:"memory_gb,omitempty" yaml:"memory_gb,omitempty"`
	Port        *int              `json:"port,omitempty" yaml:"port,omitempty"`
	Readiness   *readiness        `json:"readiness,omitempty" yaml:"readiness,omitempty"`
}

type readiness struct {
	Path    string `json:"path" yaml:"path"`
	Timeout string `json:"timeout" yaml:"timeout"`
}

type execution struct {
	Main     member    `json:"main" yaml:"main"`
	Sidecars []sidecar `json:"sidecars,omitempty" yaml:"sidecars,omitempty"`
}

type member struct {
	Command     []string          `json:"command" yaml:"command"`
	Environment string            `json:"environment,omitempty" yaml:"environment,omitempty"`
	Workdir     string            `json:"workdir,omitempty" yaml:"workdir,omitempty"`
	Env         map[string]string `json:"env,omitempty" yaml:"env,omitempty"`
	MemoryGB    float64           `json:"memory_gb,omitempty" yaml:"memory_gb,omitempty"`
}

type needs struct {
	Tools             []string      `json:"tools,omitempty" yaml:"tools,omitempty"`
	Network           bool          `json:"network,omitempty" yaml:"network,omitempty"`
	Memory            string        `json:"memory,omitempty" yaml:"memory,omitempty"`
	GPU               *gpuSelection `json:"gpu,omitempty" yaml:"gpu,omitempty"`
	CPUCores          int           `json:"cpu_cores,omitempty" yaml:"cpu_cores,omitempty"`
	MemoryGB          float64       `json:"memory_gb" yaml:"memory_gb"`
	HostMemoryGB      float64       `json:"host_memory_gb,omitempty" yaml:"host_memory_gb,omitempty"`
	MinHostMemoryGB   float64       `json:"min_host_memory_gb,omitempty" yaml:"min_host_memory_gb,omitempty"`
	MinDeviceMemoryGB float64       `json:"min_device_memory_gb,omitempty" yaml:"min_device_memory_gb,omitempty"`
	MinCPUCores       int           `json:"min_cpu_cores,omitempty" yaml:"min_cpu_cores,omitempty"`
	Platform          platform      `json:"platform" yaml:"platform"`
}

func (n needs) zero() bool { return reflect.ValueOf(n).IsZero() }

type platform struct {
	Required  []string `json:"required,omitempty" yaml:"required,omitempty"`
	Preferred []string `json:"preferred,omitempty" yaml:"preferred,omitempty"`
	Any       bool     `json:"any,omitempty" yaml:"any,omitempty"`
}

func (p platform) zero() bool { return reflect.ValueOf(p).IsZero() }

// Platforms a job may name; fake is CPU code on simulated device inventory.
var platforms = []string{"cuda", "xpu", "metal", "cpu", "fake"}

var errPlatform = &contract.APIError{Status: 400, Code: "job_platform_invalid", Message: "needs.platform takes cuda, xpu, metal, cpu, fake, any, {required: [...]} or {preferred: [...]}"}

// UnmarshalYAML accepts the shorthands with YAML's scalar coercions refused:
// a name, any, a list, or one of {required|preferred: [...]} and {any: true}.
func (p *platform) UnmarshalYAML(n *yaml.Node) error {
	list := func(n *yaml.Node) ([]string, error) {
		if n.Kind != yaml.SequenceNode || len(n.Content) == 0 {
			return nil, errPlatform
		}
		var out []string
		for _, item := range n.Content {
			if item.Kind != yaml.ScalarNode || item.Tag != "!!str" || !slices.Contains(platforms, item.Value) {
				return nil, errPlatform
			}
			out = append(out, item.Value)
		}
		return out, nil
	}
	var v platform
	var err error
	switch n.Kind {
	case yaml.ScalarNode:
		switch {
		case n.Tag == "!!null":
		case n.Tag != "!!str":
			return errPlatform
		case n.Value == "any":
			v.Any = true
		case slices.Contains(platforms, n.Value):
			v.Required = []string{n.Value}
		default:
			return errPlatform
		}
	case yaml.SequenceNode:
		v.Required, err = list(n)
	case yaml.MappingNode:
		if len(n.Content) == 0 {
			break
		}
		if len(n.Content) != 2 || n.Content[0].Tag != "!!str" {
			return errPlatform
		}
		item := n.Content[1]
		switch n.Content[0].Value {
		case "required":
			v.Required, err = list(item)
		case "preferred":
			v.Preferred, err = list(item)
		case "any":
			if item.Tag != "!!bool" || item.Value != "true" {
				return errPlatform
			}
			v.Any = true
		default:
			return errPlatform
		}
	default:
		return errPlatform
	}
	if err != nil {
		return err
	}
	*p = v
	return nil
}

// gpuSelection marshals count before devices: r6.77 writes it as a map,
// whose keys encoding/json sorts.
type gpuSelection struct {
	Count     *int     `json:"count,omitempty" yaml:"count,omitempty"`
	Devices   []string `json:"devices,omitempty" yaml:"devices,omitempty"`
	Shardable bool     `json:"shardable,omitempty" yaml:"shardable,omitempty"`
}

// UnmarshalYAML accepts the GPU capability and optional device pin.
func (g *gpuSelection) UnmarshalYAML(n *yaml.Node) error {
	bad := &contract.APIError{Status: 400, Code: "gpu_selector_invalid", Message: "needs.gpu takes a boolean shardable, an integer legacy count, and device IDs"}
	if n.Kind != yaml.MappingNode {
		return bad
	}
	var v gpuSelection
	seen := map[string]bool{}
	for i := 0; i < len(n.Content); i += 2 {
		key, item := n.Content[i].Value, n.Content[i+1]
		if seen[key] {
			return bad
		}
		seen[key] = true
		switch key {
		case "count":
			c, err := strconv.Atoi(item.Value)
			if item.Tag != "!!int" || err != nil {
				return bad
			}
			v.Count = &c
		case "shardable":
			if item.Tag != "!!bool" || item.Decode(&v.Shardable) != nil {
				return bad
			}
		case "devices":
			if item.Kind != yaml.SequenceNode {
				return bad
			}
			v.Devices = []string{}
			for _, id := range item.Content {
				if id.Tag != "!!str" {
					return bad
				}
				v.Devices = append(v.Devices, id.Value)
			}
		default:
			return bad
		}
	}
	*g = v
	return nil
}

type environment struct {
	Backend   string            `json:"backend,omitempty" yaml:"backend,omitempty"`
	Name      string            `json:"name,omitempty" yaml:"name,omitempty"`
	LockFile  string            `json:"lock_file,omitempty" yaml:"lock_file,omitempty"`
	Python    string            `json:"python,omitempty" yaml:"python,omitempty"`
	Platforms []string          `json:"platforms,omitempty" yaml:"platforms,omitempty"`
	Files     map[string][]byte `json:"files,omitempty" yaml:"-"`
}

// UnmarshalYAML takes a catalog name as a scalar, or the five fields.
func (e *environment) UnmarshalYAML(n *yaml.Node) error {
	*e = environment{}
	if n.Kind == yaml.ScalarNode {
		return n.Decode(&e.Name)
	}
	for i := 0; i < len(n.Content); i += 2 {
		if !slices.Contains([]string{"name", "lock_file", "backend", "python", "platforms"}, n.Content[i].Value) {
			return fmt.Errorf("unknown environment field %q", n.Content[i].Value)
		}
	}
	type plain environment
	return n.Decode((*plain)(e))
}

// diagnostics is r6.77's diagnostics request, field for field.
type diagnostics struct {
	Reports []diagnosticReport `json:"reports,omitempty" yaml:"reports,omitempty"`
}

type diagnosticReport struct {
	Path   string `json:"path" yaml:"path"`
	Format string `json:"format" yaml:"format"`
}

type keepFile struct {
	Path   string `json:"path" yaml:"path"`
	Format string `json:"format,omitempty" yaml:"format,omitempty"`
}

// UnmarshalYAML takes a plain path or {path, format}.
func (k *keepFile) UnmarshalYAML(n *yaml.Node) error {
	*k = keepFile{}
	if n.Kind == yaml.ScalarNode {
		return n.Decode(&k.Path)
	}
	var fields map[string]yaml.Node
	if err := n.Decode(&fields); err != nil {
		return err
	}
	for field := range fields {
		if field != "path" && field != "format" {
			return fmt.Errorf("unknown keep_on_failure field %q", field)
		}
	}
	type plain keepFile
	return n.Decode((*plain)(k))
}

type target struct {
	OS       string `json:"os" yaml:"os"`
	Arch     string `json:"arch" yaml:"arch"`
	Platform string `json:"platform" yaml:"platform"`
}

type fileRef struct {
	SHA256    string `json:"sha256" yaml:"sha256"`
	SizeBytes int64  `json:"size_bytes" yaml:"size_bytes"`
}

type manifest map[string]fileRef

type fanOut struct {
	Pieces         []fanOutPiece `json:"pieces" yaml:"pieces"`
	MaxConcurrency int           `json:"max_concurrency" yaml:"max_concurrency"`
	ShareXPU       bool          `json:"share_xpu,omitempty" yaml:"share_xpu,omitempty"`
}

type fanOutPiece struct {
	Key  string   `json:"key" yaml:"key"`
	Args []string `json:"args,omitempty" yaml:"args,omitempty"`
}

type pieceDependency struct {
	Job     string            `json:"job" yaml:"job"`
	Piece   string            `json:"piece,omitempty" yaml:"piece,omitempty"`
	Outputs map[string]string `json:"outputs" yaml:"outputs"`
}

type sharedInput struct {
	NAS           string   `json:"nas,omitempty" yaml:"nas,omitempty"`
	Local         string   `json:"-" yaml:"local,omitempty"`
	SHA256        string   `json:"sha256,omitempty" yaml:"sha256,omitempty"`
	SizeBytes     int64    `json:"size_bytes,omitempty" yaml:"size_bytes,omitempty"`
	Archive       string   `json:"archive,omitempty" yaml:"archive,omitempty"`
	UnpackedBytes int64    `json:"unpacked_bytes,omitempty" yaml:"unpacked_bytes,omitempty"`
	ManifestFile  string   `json:"manifest_file,omitempty" yaml:"manifest_file,omitempty"`
	Manifest      manifest `json:"manifest,omitempty" yaml:"manifest,omitempty"`
}

type modelSnapshot struct {
	Repo     string   `json:"repo" yaml:"repo"`
	Revision string   `json:"revision" yaml:"revision"`
	Files    []string `json:"files,omitempty" yaml:"files,omitempty"`
}

type diskNeeds struct {
	InputBytes          uint64 `json:"input_bytes,omitempty" yaml:"input_bytes,omitempty"`
	OutputBytes         uint64 `json:"output_bytes,omitempty" yaml:"output_bytes,omitempty"`
	CheckpointBytes     uint64 `json:"checkpoint_bytes,omitempty" yaml:"checkpoint_bytes,omitempty"`
	ScratchBytes        uint64 `json:"scratch_bytes,omitempty" yaml:"scratch_bytes,omitempty"`
	MinScratchBytes     uint64 `json:"min_scratch_bytes,omitempty" yaml:"min_scratch_bytes,omitempty"`
	MemoryBackedScratch bool   `json:"memory_backed_scratch,omitempty" yaml:"memory_backed_scratch,omitempty"`
}

type sizeHint struct {
	MemoryGB     float64 `json:"memory_gb,omitempty" yaml:"memory_gb,omitempty"`
	HostMemoryGB float64 `json:"host_memory_gb,omitempty" yaml:"host_memory_gb,omitempty"`
}

type workload struct {
	InputShape string  `json:"input_shape" yaml:"input_shape"`
	Units      float64 `json:"units" yaml:"units"`
}

type resumeCompatibility struct {
	CheckpointFormat string         `json:"checkpoint_format" yaml:"checkpoint_format"`
	ResultContract   string         `json:"result_contract" yaml:"result_contract"`
	Targets          []resumeTarget `json:"targets" yaml:"targets"`
}

type resumeTarget struct {
	Target      target `json:"target" yaml:"target"`
	Environment string `json:"environment" yaml:"environment"`
	ResultCheck string `json:"result_check" yaml:"result_check"`
}

// ---- Adapter file ------------------------------------------------------

type adapterFile struct {
	Schema  int              `yaml:"schema"`
	Project string           `yaml:"project"`
	Default string           `yaml:"default"`
	Entries map[string]entry `yaml:"entries"`
}

type entry struct {
	spec        `yaml:",inline"`
	Source      source      `yaml:"source,omitempty"`
	Checks      entryChecks `yaml:"checks,omitempty"`
	MemoryClass string      `yaml:"memory_class,omitempty"`
	Variants    []variant   `yaml:"variants,omitempty"`
	Version     string      `yaml:"version,omitempty"`
	Purpose     string      `yaml:"purpose,omitempty"`
	Assets      manifest    `yaml:"assets,omitempty"`
	Notes       string      `yaml:"notes,omitempty"`
	Pieces      []piece     `yaml:"pieces,omitempty"`
}

type entryChecks struct {
	Result []string `yaml:"result,omitempty"`
}

type checks struct {
	Result        []string `yaml:"result,omitempty"`
	Qualification []string `yaml:"qualification,omitempty"`
}

type variant struct {
	Quality      map[string]map[string]quality `yaml:"quality,omitempty"`
	Target       target                        `yaml:"target"`
	Environments map[string]recipe             `yaml:"environments,omitempty"`
	Needs        needs                         `yaml:"needs"`
	Execution    execution                     `yaml:"execution"`
	Setup        []string                      `yaml:"setup,omitempty"`
	Checks       checks                        `yaml:"checks,omitempty"`
	Baselines    map[string]baseline           `yaml:"baselines,omitempty"`
	References   map[string]reference          `yaml:"references,omitempty"`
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

func (s source) zero() bool { return reflect.ValueOf(s).IsZero() }

// ---- Frozen extension (an entry with variants) ---------------------------

type extension struct {
	RequirementReasons map[string]string              `yaml:"requirement_reasons,omitempty"`
	Isolation          string                         `yaml:"isolation,omitempty"`
	Reason             string                         `yaml:"reason,omitempty"`
	Outputs            []string                       `yaml:"outputs,omitempty"`
	Assets             manifest                       `yaml:"assets,omitempty"`
	DefaultClass       string                         `yaml:"default_class,omitempty"`
	Variants           []extensionVariant             `yaml:"variants,omitempty"`
	Name               string                         `yaml:"name"`
	Version            string                         `yaml:"version"`
	Purpose            string                         `yaml:"purpose"`
	Platforms          []string                       `yaml:"platforms"`
	MemoryGB           float64                        `yaml:"memory_gb"`
	HostMemoryGB       float64                        `yaml:"host_memory_gb,omitempty"`
	Resumable          bool                           `yaml:"resumable,omitempty"`
	Setup              []string                       `yaml:"setup,omitempty"`
	Run                []string                       `yaml:"run"`
	Check              []string                       `yaml:"check,omitempty"`
	Baselines          map[string]baseline            `yaml:"baselines,omitempty"`
	PlatformBaselines  map[string]map[string]baseline `yaml:"platform_baselines,omitempty"`
	Notes              string                         `yaml:"notes,omitempty"`
}

type extensionVariant struct {
	Quality      map[string]map[string]quality `yaml:"quality,omitempty"`
	References   map[string]reference          `yaml:"references,omitempty"`
	Target       target                        `yaml:"target"`
	Environments map[string]recipe             `yaml:"environments,omitempty"`
	Needs        needs                         `yaml:"needs"`
	Execution    execution                     `yaml:"execution"`
	Setup        []string                      `yaml:"setup,omitempty"`
	Check        []string                      `yaml:"check,omitempty"`
	Baselines    map[string]baseline           `yaml:"baselines,omitempty"`
}

// recipe is the authored part of contract.EnvironmentRecipe.
type recipe struct {
	Manifest    string   `yaml:"manifest,omitempty"`
	Environment string   `yaml:"environment,omitempty"`
	Backend     string   `yaml:"backend,omitempty"`
	Python      string   `yaml:"python,omitempty"`
	LockFile    string   `yaml:"lock_file,omitempty"`
	Binary      string   `yaml:"binary,omitempty"`
	Build       []string `yaml:"build,omitempty"`
}

type baseline struct {
	Input     string  `yaml:"input"`
	Output    string  `yaml:"output"`
	Measure   string  `yaml:"measure"`
	Absolute  float64 `yaml:"absolute,omitempty"`
	Relative  float64 `yaml:"relative,omitempty"`
	Native    string  `yaml:"native"`
	Variation string  `yaml:"variation"`
}

type quality struct {
	Reference      string   `yaml:"reference"`
	Value          *float64 `yaml:"value"`
	ReferenceValue *float64 `yaml:"reference_value"`
	MarginOfError  *float64 `yaml:"margin_of_error"`
}

type reference struct {
	InputShape string  `yaml:"input_shape"`
	Unit       string  `yaml:"unit"`
	Units      float64 `yaml:"units"`
}

var errOneDocument = errors.New("expected one YAML document")
