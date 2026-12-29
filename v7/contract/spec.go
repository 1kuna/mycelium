package contract

import (
	"bytes"
	"cmp"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"path"
	"slices"
	"time"
)

const WorkerDataEphemeral = "ephemeral"

// Stays says why a job that is run as l can't be frozen whole and moved, "" if
// it can. The queue asks this once for each launch, and every later step goes
// by the answer. noGuest is why a guest couldn't run it before.
//
// Such a save holds the job's memory, its settings and the files it opened, so
// production and private work is never saved that way. A job that doesn't say it
// is unsandboxed may use its machine's files and network too: its guest notices
// that while it runs, and it starts over there.
func (s *Spec) Stays(l *Launch, noGuest string) string {
	v := &l.Variant
	switch {
	case s.EffectiveClass() == "production":
		return "production work is never saved whole"
	case l.WorkerData != "":
		return "its data must not outlive it on a machine"
	case s.Resumable:
		return "it keeps saves of its own"
	case s.Isolation == "unsandboxed" || v.Isolation == "unsandboxed":
		return "it runs unsandboxed"
	case len(l.Devices) != 0:
		return "a program on a GPU can't be frozen whole, and it keeps no saves"
	case v.Network:
		return "it uses the network, and would have another address where it carries on"
	case v.Sidecars || len(v.SidecarEnvironments) != 0:
		return "it has a sidecar"
	case l.Extension != nil || l.Check:
		return "it has an extension"
	case v.Form != nil:
		return "it runs in a rebuilt form"
	case noGuest != "":
		return "a guest can't run it: " + noGuest
	}
	return ""
}

// TrialIdentity lets a retry find a pending or failed qualification.
// Neither value is evidence about what the worker actually ran.
type TrialIdentity struct {
	Scope    string `json:"scope"`    // invocation, route and implementation
	Revision string `json:"revision"` // changes on requalification after rollback
}

// Spec is the job submission body of POST /api/jobs, field for field the
// r6.77 wire form. The queue decodes it with unknown fields refused
// (generic code request_invalid, field named). Authoring YAML (adapter
// entries, `myce submit job.yaml`) lowers to this form in package author.
//
// Fields marked "folded" are written by FoldAdvanced from Advanced; a stored
// spec never carries Advanced. Fields marked "client" are set by the CLI or
// Python client, never by a person.
type Spec struct {
	Name          string `json:"name" yaml:"name"`
	Project       string `json:"project" yaml:"project"`
	JobPriority   string `json:"job_priority,omitempty" yaml:"job_priority,omitempty"`
	Priority      string `json:"priority" yaml:"priority"`
	Class         string `json:"class,omitempty" yaml:"class,omitempty"`
	SubmissionKey string `json:"submission_key,omitempty" yaml:"submission_key,omitempty"`
	Supersedes    string `json:"supersedes,omitempty" yaml:"supersedes,omitempty"`

	Run       RunSpec        `json:"run" yaml:"run"`
	Needs     ResourceNeeds  `json:"needs" yaml:"needs"`
	Execution *ExecutionSpec `json:"execution,omitempty" yaml:"execution,omitempty"`
	Args      []string       `json:"args,omitempty" yaml:"args,omitempty"`

	Environment  Environment       `json:"environment,omitempty" yaml:"environment,omitempty"`
	Targets      []ExecutionTarget `json:"targets,omitempty" yaml:"targets,omitempty"`
	OptionalNode *NodeFallback     `json:"optional_node,omitempty" yaml:"-"`

	Extension       string          `json:"extension,omitempty" yaml:"extension,omitempty"`
	ExtensionDigest string          `json:"extension_digest,omitempty" yaml:"extension_digest,omitempty"`
	ExtensionCheck  json.RawMessage `json:"extension_check,omitempty" yaml:"extension_check,omitempty"` // owned by package env

	Files   FileManifest      `json:"files,omitempty" yaml:"files,omitempty"`
	Inputs  map[string]string `json:"inputs,omitempty" yaml:"inputs,omitempty"`
	Outputs map[string]string `json:"outputs,omitempty" yaml:"outputs,omitempty"`
	// Reference names the expected results of this exact invocation. Only
	// their identities travel. Reference bytes are never staged or retained.
	Reference      FileManifest             `json:"reference,omitempty" yaml:"-"`
	VerifiedOnly   bool                     `json:"verified_only,omitempty" yaml:"-"`
	Trial          *TrialIdentity           `json:"trial,omitempty" yaml:"-"`
	SharedInputs   map[string]SharedInput   `json:"shared_inputs,omitempty" yaml:"shared_inputs,omitempty"`
	ModelSnapshots map[string]ModelSnapshot `json:"model_snapshots,omitempty" yaml:"model_snapshots,omitempty"`

	Pipeline *PipelineSpec    `json:"pipeline,omitempty" yaml:"pipeline,omitempty"`
	FanOut   *FanOut          `json:"fan_out,omitempty" yaml:"fan_out,omitempty"`
	After    *PieceDependency `json:"after,omitempty" yaml:"after,omitempty"`

	Deadline *time.Time `json:"deadline,omitempty" yaml:"deadline,omitempty"`
	Logs     string     `json:"logs,omitempty" yaml:"logs,omitempty"`

	// Folded from Advanced.
	Resumable           bool                 `json:"resumable" yaml:"resumable"`
	CheckpointPolicy    string               `json:"checkpoint_policy,omitempty" yaml:"-"`
	ResumeCompatibility *ResumeCompatibility `json:"resume_compatibility,omitempty" yaml:"resume_compatibility,omitempty"`
	Preemptible         bool                 `json:"preemptible,omitempty" yaml:"preemptible,omitempty"`
	WallTime            string               `json:"wall_time,omitempty" yaml:"wall_time,omitempty"`
	CheckpointGrace     string               `json:"checkpoint_grace,omitempty" yaml:"checkpoint_grace,omitempty"`
	GiveUpAt            *time.Time           `json:"give_up_at,omitempty" yaml:"give_up_at,omitempty"`
	StartBy             *time.Time           `json:"start_by,omitempty" yaml:"start_by,omitempty"`
	StartWindow         string               `json:"start_window,omitempty" yaml:"start_window,omitempty"`
	ExpectedMinutes     float64              `json:"expected_minutes,omitempty" yaml:"expected_minutes,omitempty"`
	Isolation           string               `json:"isolation,omitempty" yaml:"isolation,omitempty"`
	Reason              string               `json:"reason,omitempty" yaml:"reason,omitempty"`
	RequirementReasons  map[string]string    `json:"requirement_reasons,omitempty" yaml:"requirement_reasons,omitempty"`
	RequireTarget       bool                 `json:"require_target,omitempty" yaml:"require_target,omitempty"`
	OnlyPlatform        bool                 `json:"only_platform,omitempty" yaml:"-"` // the caller chose this GPU maker: run it there and nowhere else
	AllowedMachines     []string             `json:"allowed_machines,omitempty" yaml:"allowed_machines,omitempty"`
	ExcludedMachines    []string             `json:"excluded_machines,omitempty" yaml:"excluded_machines,omitempty"`
	KeepOnFailure       []KeepFile           `json:"keep_on_failure,omitempty" yaml:"keep_on_failure,omitempty"`
	Diagnostics         *Diagnostics         `json:"diagnostics,omitempty" yaml:"diagnostics,omitempty"` // r6.77; folded into KeepOnFailure at submit
	Disk                *DiskNeeds           `json:"disk,omitempty" yaml:"disk,omitempty"`
	SizeHint            SizeHint             `json:"size_hint,omitempty" yaml:"size_hint,omitempty"`
	MemoryLimitGB       *float64             `json:"memory_limit_gb,omitempty" yaml:"memory_limit_gb,omitempty"`
	WorkerData          string               `json:"worker_data,omitempty" yaml:"-"`
	AllowCPUFallback    bool                 `json:"allow_cpu_fallback,omitempty" yaml:"-"`
	ExclusiveDevice     bool                 `json:"exclusive_device,omitempty" yaml:"-"`
	Workload            *Workload            `json:"workload,omitempty" yaml:"workload,omitempty"`

	// Client-set.
	AuthoringOrigin     string         `json:"authoring_origin,omitempty" yaml:"-"`
	ReplicaDrainSeconds int            `json:"replica_drain_seconds,omitempty" yaml:"-"`
	ReplicaSpare        bool           `json:"replica_spare,omitempty" yaml:"-"` // take only room that waiting jobs leave; a low job then also gives it back as soon as more urgent work wants it
	PlacementCost       *PlacementCost `json:"placement_cost,omitempty" yaml:"-"`
	PrepareSource       bool           `json:"prepare_source,omitempty" yaml:"-"`
	ProfileMemory       string         `json:"profile_memory,omitempty" yaml:"-"`

	// Advanced is the authoring section. FoldAdvanced moves it onto the
	// flat fields above before validation; stored specs never carry it.
	Advanced *Advanced `json:"advanced,omitempty" yaml:"advanced,omitempty"`
}

// PlacementCost estimates service after setup. A resident may live long
// past the request being priced, so this never supplies a wall time.
// Version 1 is advisory. Version 2 binds one exclusive card and covers each
// allowed number of other host holders, starting at zero in ascending order.
type PlacementCost struct {
	Version int             `json:"version"`
	Rows    []PlacementTime `json:"rows"`
}

// HostLimit includes the resident itself. Zero leaves sharing unrestricted.
func (c *PlacementCost) HostLimit() int {
	if c != nil && c.Version == 2 {
		return len(c.Rows)
	}
	return 0
}

// HostPeers counts other holders on the machine, including DevicePeers.
// A CPU route leaves Device and Fingerprint empty.
type PlacementTime struct {
	Machine     string `json:"machine"`
	Inventory   string `json:"inventory"`
	Variant     int    `json:"variant"`
	Device      string `json:"device,omitempty"`
	Fingerprint string `json:"fingerprint,omitempty"`
	HostPeers   int    `json:"host_peers"`
	DevicePeers int    `json:"device_peers"`
	LowUS       int64  `json:"low_us"`
	HighUS      int64  `json:"high_us"`
}

// ComparisonWork binds the result policy to the complete frozen invocation.
// The scheduler adds the concrete execution target and the worker identity.
// A new key, priority or narrower list of backends can reuse the same proof.
func (s Spec) ComparisonWork() WorkKey {
	data, _ := json.Marshal(struct {
		Project, Isolation, WorkerData string
		PrepareSource                  bool
		Run                            RunSpec
		Environment                    Environment
		Files, Reference               FileManifest
		Outputs                        map[string]string
		Tools                          []string
		Cores                          int
		Network                        bool
	}{s.Project, s.Isolation, s.WorkerData, s.PrepareSource, s.Run, s.Environment,
		s.Files, s.Reference, s.Outputs, s.Needs.Tools, s.Needs.CPUCores, s.Needs.Network})
	sum := sha256.Sum256(data)
	return WorkKey("sibling:" + hex.EncodeToString(sum[:]))
}

// ColdRAMLimit is the explicit cap eligible for first-run admission.
func (s *Spec) ColdRAMLimit() uint64 {
	if limit := s.MemoryLimitGB; limit != nil && *limit > 0 && *limit*(1<<30) < 1<<64 {
		return uint64(*limit * (1 << 30))
	}
	return 0
}

// public keeps the spec fields r6.77's status projection kept: identity,
// scheduling and placement, and an extension check's work and timeout.
// Everything else is in SpecOmitted. An extension check keeps r6.77's
// required keys, work and directory, with directory always "" (its value
// is private, as r6.77's projection left it).
func (s Spec) public() Spec {
	p := Spec{Name: s.Name, Project: s.Project, Priority: s.Priority, JobPriority: s.JobPriority, Class: s.Class, SubmissionKey: s.SubmissionKey,
		Needs: s.Needs, Logs: s.Logs, Deadline: s.Deadline, Resumable: s.Resumable, Preemptible: s.Preemptible,
		StartBy: s.StartBy, StartWindow: s.StartWindow, AllowedMachines: s.AllowedMachines, ExcludedMachines: s.ExcludedMachines,
		Workload: s.Workload, AuthoringOrigin: s.AuthoringOrigin, WorkerData: s.WorkerData}
	var check map[string]json.RawMessage
	if json.Unmarshal(s.ExtensionCheck, &check) == nil && check != nil {
		kept := map[string]json.RawMessage{"work": json.RawMessage(`""`), "directory": json.RawMessage(`""`)}
		for _, k := range []string{"work", "timeout"} {
			if v, ok := check[k]; ok {
				kept[k] = v
			}
		}
		p.ExtensionCheck, _ = json.Marshal(kept)
	}
	return p
}

// CheckIdentity binds a reserved check to the physical device seen at resolution.
func (s Spec) CheckIdentity() string {
	if len(s.ExtensionCheck) == 0 {
		return ""
	}
	var check struct {
		Identity string `json:"device_identity"`
	}
	if json.Unmarshal(s.ExtensionCheck, &check) != nil {
		return ""
	}
	return check.Identity
}

// SpecOmitted is every spec path a reply never carries (public), sorted.
var SpecOmitted = []string{
	"advanced", "after", "allow_cpu_fallback", "args", "checkpoint_grace", "checkpoint_policy", "diagnostics", "disk", "environment",
	"exclusive_device", "execution", "expected_minutes", "extension", "extension_check.*", "extension_digest", "fan_out",
	"files", "give_up_at", "inputs", "isolation", "keep_on_failure", "memory_limit_gb", "model_snapshots", "only_platform", "optional_node", "outputs",
	"pipeline", "placement_cost", "prepare_source", "profile_memory", "reason", "reference", "replica_drain_seconds", "replica_spare", "require_target", "requirement_reasons", "resume_compatibility",
	"run", "shared_inputs", "size_hint", "supersedes", "targets", "trial", "verified_only", "wall_time",
}

type RunSpec struct {
	Command  []string          `json:"command" yaml:"command"`
	Workdir  string            `json:"workdir,omitempty" yaml:"workdir,omitempty"`
	Env      map[string]string `json:"env,omitempty" yaml:"env,omitempty"`
	Sidecars []Sidecar         `json:"sidecars,omitempty" yaml:"sidecars,omitempty"`
	MemoryGB float64           `json:"memory_gb,omitempty" yaml:"memory_gb,omitempty"`

	// PlatformTools augments the common tools for each native build route.
	PlatformTools map[string][]string `json:"platform_tools,omitempty" yaml:"-"`
}

type Sidecar struct {
	Name        string            `json:"name" yaml:"name"`
	Command     []string          `json:"command" yaml:"command"`
	Environment string            `json:"environment,omitempty" yaml:"environment,omitempty"`
	Env         map[string]string `json:"env,omitempty" yaml:"env,omitempty"`
	MemoryGB    float64           `json:"memory_gb,omitempty" yaml:"memory_gb,omitempty"`
	Port        *int              `json:"port,omitempty" yaml:"port,omitempty"`
	Readiness   *Readiness        `json:"readiness,omitempty" yaml:"readiness,omitempty"`
}

type Readiness struct {
	Path    string `json:"path" yaml:"path"`
	Timeout string `json:"timeout" yaml:"timeout"`
}

type ExecutionSpec struct {
	Main     ExecutionMember `json:"main" yaml:"main"`
	Sidecars []Sidecar       `json:"sidecars,omitempty" yaml:"sidecars,omitempty"`
}

type ExecutionMember struct {
	Command     []string          `json:"command" yaml:"command"`
	Environment string            `json:"environment,omitempty" yaml:"environment,omitempty"`
	Workdir     string            `json:"workdir,omitempty" yaml:"workdir,omitempty"`
	Env         map[string]string `json:"env,omitempty" yaml:"env,omitempty"`
	MemoryGB    float64           `json:"memory_gb,omitempty" yaml:"memory_gb,omitempty"`
}

// ResourceNeeds: declared sizes are estimates for a first run, never a
// charge once the work has a measured peak (memory v2).
type ResourceNeeds struct {
	Platform          Platform      `json:"platform" yaml:"platform"`
	CPUCores          int           `json:"cpu_cores,omitempty" yaml:"cpu_cores,omitempty"`
	MinCPUCores       int           `json:"min_cpu_cores,omitempty" yaml:"min_cpu_cores,omitempty"`
	MemoryGB          float64       `json:"memory_gb" yaml:"memory_gb"`
	HostMemoryGB      float64       `json:"host_memory_gb,omitempty" yaml:"host_memory_gb,omitempty"`
	MinHostMemoryGB   float64       `json:"min_host_memory_gb,omitempty" yaml:"min_host_memory_gb,omitempty"`
	MinDeviceMemoryGB float64       `json:"min_device_memory_gb,omitempty" yaml:"min_device_memory_gb,omitempty"`
	Memory            string        `json:"memory,omitempty" yaml:"memory,omitempty"`
	GPU               *GPUSelection `json:"gpu,omitempty" yaml:"gpu,omitempty"`
	Tools             []string      `json:"tools,omitempty" yaml:"tools,omitempty"`
	Network           bool          `json:"network,omitempty" yaml:"network,omitempty"`
}

// RequiresDevice distinguishes a hard requirement from a list of supported
// platforms. Explicit CPU fallback can relax a selector, never a pin or minimum.
func (n ResourceNeeds) RequiresDevice(allowCPUFallback bool) bool {
	return n.MinDeviceMemoryGB > 0 || n.GPU != nil && (!allowCPUFallback || len(n.GPU.Devices) > 0)
}

// Platform is encoded as an object. Queue requests also accept the
// shorthand string or list used by older clients and authored files.
type Platform struct {
	Required  []string `json:"required,omitempty" yaml:"required,omitempty"`
	Preferred []string `json:"preferred,omitempty" yaml:"preferred,omitempty"`
	Any       bool     `json:"any,omitempty" yaml:"any,omitempty"`
}

// UnmarshalJSON accepts legacy shorthands without weakening strict object
// decoding for requests.
func (p *Platform) UnmarshalJSON(data []byte) error {
	switch data[0] {
	case '"':
		var name string
		if err := json.Unmarshal(data, &name); err != nil {
			return err
		}
		if name == "any" {
			*p = Platform{Any: true}
		} else {
			*p = Platform{Required: []string{name}}
		}
	case '[':
		var names []string
		if err := json.Unmarshal(data, &names); err != nil {
			return err
		}
		if len(names) == 0 {
			return fmt.Errorf("needs.platform must name at least one platform")
		}
		*p = Platform{Required: names}
	default:
		type object Platform
		decoder := json.NewDecoder(bytes.NewReader(data))
		decoder.DisallowUnknownFields()
		return decoder.Decode((*object)(p))
	}
	return nil
}

type GPUSelection struct {
	Devices   []string `json:"devices,omitempty" yaml:"devices,omitempty"`
	Count     *int     `json:"count,omitempty" yaml:"count,omitempty"` // legacy; placement determines the count
	Shardable bool     `json:"shardable,omitempty" yaml:"shardable,omitempty"`
}

// Invalid identifies an invalid GPU selector field. Legacy positive counts
// are accepted for wire compatibility; the planner chooses the actual width.
func (g *GPUSelection) Invalid() (field, message string) {
	if g == nil {
		return "", ""
	}
	if len(g.Devices) > 1 {
		return "devices", "a device pin names one device; declare memory_gb and shardable for multi-card placement"
	}
	if g.Count != nil && *g.Count <= 0 {
		return "count", "GPU count must be positive"
	}
	return "", ""
}

// NodeFallback is the execution recipe the client would have submitted without
// an automatically selected pnpm or Yarn lock.
type NodeFallback struct {
	Environment Environment       `json:"environment"`
	Targets     []ExecutionTarget `json:"targets,omitempty"`
	Tools       []string          `json:"tools,omitempty"`
}

func (s Spec) WithoutOptionalNode() Spec {
	fallback := s.OptionalNode
	s.Environment, s.Targets, s.Needs.Tools = fallback.Environment, fallback.Targets, fallback.Tools
	s.OptionalNode = nil
	return s
}

type Environment struct {
	Backend   string            `json:"backend,omitempty" yaml:"backend,omitempty"`
	Name      string            `json:"name,omitempty" yaml:"name,omitempty"`
	LockFile  string            `json:"lock_file,omitempty" yaml:"lock_file,omitempty"`
	Python    string            `json:"python,omitempty" yaml:"python,omitempty"`
	Platforms []string          `json:"platforms,omitempty" yaml:"platforms,omitempty"`
	Files     map[string][]byte `json:"files,omitempty" yaml:"-"`
}

// UnmarshalJSON treats an authored environment string as its name. The
// caller still validates whether a named environment is allowed.
func (e *Environment) UnmarshalJSON(data []byte) error {
	if data[0] == '"' {
		var name string
		if err := json.Unmarshal(data, &name); err != nil {
			return err
		}
		*e = Environment{Name: name}
		return nil
	}
	type object Environment
	d := json.NewDecoder(bytes.NewReader(data))
	d.DisallowUnknownFields()
	return d.Decode((*object)(e))
}

// ExecutionTarget is one exact software target: os, arch and backend.
type ExecutionTarget struct {
	OS       string `json:"os" yaml:"os"`
	Arch     string `json:"arch" yaml:"arch"`
	Platform string `json:"platform" yaml:"platform"`
}

type FanOut struct {
	Pieces         []FanOutPiece `json:"pieces" yaml:"pieces"`
	MaxConcurrency int           `json:"max_concurrency" yaml:"max_concurrency"`
	ShareXPU       bool          `json:"share_xpu,omitempty" yaml:"share_xpu,omitempty"`
}

type FanOutPiece struct {
	Key  string   `json:"key" yaml:"key"`
	Args []string `json:"args,omitempty" yaml:"args,omitempty"`
}

type PieceDependency struct {
	Job     string            `json:"job" yaml:"job"`
	Piece   string            `json:"piece,omitempty" yaml:"piece,omitempty"`
	Outputs map[string]string `json:"outputs" yaml:"outputs"`
}

type SharedInput struct {
	NAS           string       `json:"nas,omitempty" yaml:"nas,omitempty"`
	Local         string       `json:"-" yaml:"local,omitempty"`
	SHA256        string       `json:"sha256,omitempty" yaml:"sha256,omitempty"`
	SizeBytes     int64        `json:"size_bytes,omitempty" yaml:"size_bytes,omitempty"`
	Archive       string       `json:"archive,omitempty" yaml:"archive,omitempty"`
	UnpackedBytes int64        `json:"unpacked_bytes,omitempty" yaml:"unpacked_bytes,omitempty"`
	ManifestFile  string       `json:"manifest_file,omitempty" yaml:"manifest_file,omitempty"`
	Manifest      FileManifest `json:"manifest,omitempty" yaml:"manifest,omitempty"`
}

type ModelSnapshot struct {
	Repo     string   `json:"repo" yaml:"repo"`
	Revision string   `json:"revision" yaml:"revision"`
	Files    []string `json:"files,omitempty" yaml:"files,omitempty"`
}

type KeepFile struct {
	Path   string `json:"path" yaml:"path"`
	Format string `json:"format,omitempty" yaml:"format,omitempty"`
}

type keepFileObject KeepFile

// UnmarshalJSON accepts an authored path shorthand. Stored specs and replies
// still marshal the same object.
func (k *KeepFile) UnmarshalJSON(data []byte) error {
	if data[0] == '"' {
		var path string
		if err := json.Unmarshal(data, &path); err != nil {
			return err
		}
		*k = KeepFile{Path: path}
		return nil
	}
	d := json.NewDecoder(bytes.NewReader(data))
	d.DisallowUnknownFields()
	return d.Decode((*keepFileObject)(k))
}

// Diagnostics is r6.77's request to keep report files when the command
// fails (r6.77 also parsed their JUnit failures into a summary, which v7
// retired with the other reply diagnostics). Each report is a
// keep_on_failure entry with its format.
type Diagnostics struct {
	Reports []KeepFile `json:"reports,omitempty" yaml:"reports,omitempty"`
}

// UnmarshalJSON keeps the legacy reports field object-only, as in YAML.
func (d *Diagnostics) UnmarshalJSON(data []byte) error {
	var wire struct {
		Reports json.RawMessage `json:"reports"`
	}
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&wire); err != nil || wire.Reports == nil {
		return err
	}
	decoder = json.NewDecoder(bytes.NewReader(wire.Reports))
	decoder.DisallowUnknownFields()
	var reports []keepFileObject
	if err := decoder.Decode(&reports); err != nil {
		return err
	}
	if reports == nil {
		d.Reports = nil
	} else {
		d.Reports = make([]KeepFile, len(reports))
		for i, report := range reports {
			d.Reports[i] = KeepFile(report)
		}
	}
	return nil
}

// FoldDiagnostics moves r6.77's diagnostics reports onto KeepOnFailure.
// Submit folds after it answers the submission key, whose r6.77
// fingerprint covers diagnostics as submitted; a stored spec never carries
// them.
func (s *Spec) FoldDiagnostics() {
	d := s.Diagnostics
	s.Diagnostics = nil
	if d == nil {
		return
	}
	for _, r := range d.Reports {
		if !slices.ContainsFunc(s.KeepOnFailure, func(k KeepFile) bool { return k.Path == r.Path }) {
			s.KeepOnFailure = append(slices.Clip(s.KeepOnFailure), r)
		}
	}
}

type DiskNeeds struct {
	InputBytes      uint64 `json:"input_bytes,omitempty" yaml:"input_bytes,omitempty"`
	OutputBytes     uint64 `json:"output_bytes,omitempty" yaml:"output_bytes,omitempty"`
	CheckpointBytes uint64 `json:"checkpoint_bytes,omitempty" yaml:"checkpoint_bytes,omitempty"`
	ScratchBytes    uint64 `json:"scratch_bytes,omitempty" yaml:"scratch_bytes,omitempty"`
	MinScratchBytes uint64 `json:"min_scratch_bytes,omitempty" yaml:"min_scratch_bytes,omitempty"`
}

type SizeHint struct {
	MemoryGB     float64 `json:"memory_gb,omitempty" yaml:"memory_gb,omitempty"`
	HostMemoryGB float64 `json:"host_memory_gb,omitempty" yaml:"host_memory_gb,omitempty"`
}

type Workload struct {
	InputShape string  `json:"input_shape" yaml:"input_shape"`
	Units      float64 `json:"units" yaml:"units"`
}

type ResumeCompatibility struct {
	CheckpointFormat string         `json:"checkpoint_format" yaml:"checkpoint_format"`
	ResultContract   string         `json:"result_contract" yaml:"result_contract"`
	Targets          []ResumeTarget `json:"targets" yaml:"targets"`
}

type ResumeTarget struct {
	Target      ExecutionTarget `json:"target" yaml:"target"`
	Environment string          `json:"environment" yaml:"environment"`
	ResultCheck string          `json:"result_check" yaml:"result_check"`
}

// Advanced is the authoring section. Every field folds onto Spec.
type Advanced struct {
	Resumable           bool                 `json:"resumable,omitempty" yaml:"resumable,omitempty"`
	CheckpointPolicy    string               `json:"checkpoint,omitempty" yaml:"checkpoint,omitempty"`
	ResumeCompatibility *ResumeCompatibility `json:"resume_compatibility,omitempty" yaml:"resume_compatibility,omitempty"`
	Preemptible         bool                 `json:"preemptible,omitempty" yaml:"preemptible,omitempty"`
	WorkerData          string               `json:"worker_data,omitempty" yaml:"worker_data,omitempty"`
	AllowCPUFallback    bool                 `json:"allow_cpu_fallback,omitempty" yaml:"allow_cpu_fallback,omitempty"`
	Exclusive           string               `json:"exclusive,omitempty" yaml:"exclusive,omitempty"`
	ExclusiveDevice     bool                 `json:"exclusive_device,omitempty" yaml:"exclusive_device,omitempty"`
	Isolation           string               `json:"isolation,omitempty" yaml:"isolation,omitempty"`
	Reason              string               `json:"reason,omitempty" yaml:"reason,omitempty"`
	WallTime            string               `json:"wall_time,omitempty" yaml:"wall_time,omitempty"`
	CheckpointGrace     string               `json:"checkpoint_grace,omitempty" yaml:"checkpoint_grace,omitempty"`
	GiveUpAt            *time.Time           `json:"give_up_at,omitempty" yaml:"give_up_at,omitempty"`
	ExpectedMinutes     float64              `json:"expected_minutes,omitempty" yaml:"expected_minutes,omitempty"`
	StartBy             *time.Time           `json:"start_by,omitempty" yaml:"start_by,omitempty"`
	StartWindow         string               `json:"start_window,omitempty" yaml:"start_window,omitempty"`
	Disk                *DiskNeeds           `json:"disk,omitempty" yaml:"disk,omitempty"`
	SizeHint            SizeHint             `json:"size_hint,omitempty" yaml:"size_hint,omitempty"`
	MemoryLimitGB       *float64             `json:"memory_limit_gb,omitempty" yaml:"memory_limit_gb,omitempty"`
	Pin                 *Pin                 `json:"pin,omitempty" yaml:"pin,omitempty"`
	AllowedMachines     []string             `json:"allowed_machines,omitempty" yaml:"allowed_machines,omitempty"`
	ExcludedMachines    []string             `json:"excluded_machines,omitempty" yaml:"excluded_machines,omitempty"`
	RequirementReasons  map[string]string    `json:"requirement_reasons,omitempty" yaml:"requirement_reasons,omitempty"`
	RequireTarget       bool                 `json:"require_target,omitempty" yaml:"require_target,omitempty"`
	Logs                string               `json:"logs,omitempty" yaml:"logs,omitempty"`
	KeepOnFailure       []KeepFile           `json:"keep_on_failure,omitempty" yaml:"keep_on_failure,omitempty"`
}

// Pin is the one reasoned hard placement.
type Pin struct {
	Host   string `json:"host,omitempty" yaml:"host,omitempty"`
	Device string `json:"device,omitempty" yaml:"device,omitempty"`
	Target string `json:"target,omitempty" yaml:"target,omitempty"`
	Reason string `json:"reason" yaml:"reason"`
}

// Extension is a registered extension (POST /api/extensions), the r6.77 form.
type Extension struct {
	Name                     string                                  `json:"name" yaml:"name"`
	Version                  string                                  `json:"version" yaml:"version"`
	Purpose                  string                                  `json:"purpose" yaml:"purpose"`
	Platforms                []string                                `json:"platforms" yaml:"platforms"`
	MemoryGB                 float64                                 `json:"memory_gb" yaml:"memory_gb"`
	HostMemoryGB             float64                                 `json:"host_memory_gb,omitempty" yaml:"host_memory_gb,omitempty"`
	Resumable                bool                                    `json:"resumable,omitempty" yaml:"resumable,omitempty"`
	Setup                    []string                                `json:"setup,omitempty" yaml:"setup,omitempty"`
	Run                      []string                                `json:"run" yaml:"run"`
	Check                    []string                                `json:"check,omitempty" yaml:"check,omitempty"`
	Outputs                  []string                                `json:"outputs,omitempty" yaml:"outputs,omitempty"`
	Assets                   FileManifest                            `json:"assets,omitempty" yaml:"assets,omitempty"`
	DefaultClass             string                                  `json:"default_class,omitempty" yaml:"default_class,omitempty"`
	Variants                 []ExtensionVariant                      `json:"variants,omitempty" yaml:"variants,omitempty"`
	Baselines                map[string]ExtensionBaseline            `json:"baselines,omitempty" yaml:"baselines,omitempty"`
	PlatformBaselines        map[string]map[string]ExtensionBaseline `json:"platform_baselines,omitempty" yaml:"platform_baselines,omitempty"`
	Notes                    string                                  `json:"notes,omitempty" yaml:"notes,omitempty"`
	RequirementReasons       map[string]string                       `json:"requirement_reasons,omitempty" yaml:"requirement_reasons,omitempty"`
	Isolation                string                                  `json:"isolation,omitempty" yaml:"isolation,omitempty"`
	Reason                   string                                  `json:"reason,omitempty" yaml:"reason,omitempty"`
	SandboxDefault           bool                                    `json:"sandbox_default,omitempty" yaml:"-"`
	Files                    map[string][]byte                       `json:"files,omitempty" yaml:"-"`
	FilesRef                 *FileRef                                `json:"files_ref,omitempty" yaml:"-"`
	Digest                   string                                  `json:"digest" yaml:"-"`
	ProductionParityRequired bool                                    `json:"production_parity_required,omitempty" yaml:"-"`
}

type ExtensionVariant struct {
	Target       ExecutionTarget                          `json:"target" yaml:"target"`
	Environments map[string]EnvironmentRecipe             `json:"environments,omitempty" yaml:"environments,omitempty"`
	Needs        ResourceNeeds                            `json:"needs" yaml:"needs"`
	Execution    ExecutionSpec                            `json:"execution" yaml:"execution"`
	Setup        []string                                 `json:"setup,omitempty" yaml:"setup,omitempty"`
	Check        []string                                 `json:"check,omitempty" yaml:"check,omitempty"`
	Baselines    map[string]ExtensionBaseline             `json:"baselines,omitempty" yaml:"baselines,omitempty"`
	Quality      map[string]map[string]QualityMeasurement `json:"quality,omitempty" yaml:"quality,omitempty"`
	References   map[string]WorkReference                 `json:"references,omitempty" yaml:"references,omitempty"`
}

// EnvironmentRecipe is one locked environment. Key is its content identity:
// equal keys build equal environments on equal targets.
type EnvironmentRecipe struct {
	Key              string            `json:"key" yaml:"-"`
	ImageKey         string            `json:"image_key,omitempty" yaml:"-"`        // identity of the isolated image
	UnhashedImage    bool              `json:"unhashed_image,omitempty" yaml:"-"`   // its lock has pins without hashes: only a worker with UnhashedImages builds that image
	StagingEstimate  uint64            `json:"staging_estimate,omitempty" yaml:"-"` // estimated isolated build volume bytes from the lock
	WheelProject     string            `json:"wheel_project,omitempty" yaml:"-"`    // scope of uploaded wheel artifacts
	PublicPackages   bool              `json:"public_packages,omitempty" yaml:"-"`  // verified public lock, isolated from ordinary package caches
	Platform         string            `json:"platform" yaml:"-"`
	Retarget         bool              `json:"retarget,omitempty" yaml:"-"` // the lock is for another GPU: rebuild it for Platform first
	Backend          string            `json:"backend,omitempty" yaml:"backend,omitempty"`
	Environment      string            `json:"environment,omitempty" yaml:"environment,omitempty"`
	Manifest         string            `json:"manifest,omitempty" yaml:"manifest,omitempty"`
	LockFile         string            `json:"lock_file,omitempty" yaml:"lock_file,omitempty"`
	Python           string            `json:"python,omitempty" yaml:"python,omitempty"`
	Binary           string            `json:"binary,omitempty" yaml:"binary,omitempty"`
	BinaryRelative   string            `json:"binary_relative,omitempty" yaml:"-"`
	Build            []string          `json:"build,omitempty" yaml:"build,omitempty"`
	Files            map[string][]byte `json:"files,omitempty" yaml:"-"`
	FilesRef         *FileRef          `json:"files_ref,omitempty" yaml:"-"`
	Assets           FileManifest      `json:"assets,omitempty" yaml:"-"`
	InputDigest      string            `json:"input_digest,omitempty" yaml:"-"`
	Target           *ExecutionTarget  `json:"target,omitempty" yaml:"-"`
	NodeLayerTargets []ExecutionTarget `json:"node_layer_targets,omitempty" yaml:"-"`
	Launch           json.RawMessage   `json:"launch,omitempty" yaml:"-"`      // r6.77 internal; ignored by v7
	Preparation      json.RawMessage   `json:"preparation,omitempty" yaml:"-"` // r6.77 internal; ignored by v7

	TargetStaging              map[ExecutionTarget]uint64 `json:"-" yaml:"-"`                                       // derived estimates keyed by OS and architecture
	StagingHint                *TargetStagingEstimate     `json:"staging_hint,omitempty" yaml:"-"`                  // worker-specific estimate in a persisted prewarm plan
	AllPlatformStagingEstimate uint64                     `json:"all_platform_staging_estimate,omitempty" yaml:"-"` // recovery budget on a selected image
}

type TargetStagingEstimate struct {
	Target ExecutionTarget `json:"target"`
	Bytes  uint64          `json:"bytes"`
}

func (r *EnvironmentRecipe) LockedWheels() bool {
	return r != nil && (r.Backend == "" || r.Backend == "uv") && path.Base(r.LockFile) == "pylock.toml"
}

func (r *EnvironmentRecipe) IsolatedImage() bool {
	return r != nil && r.ImageKey != "" && r.Key == r.ImageKey
}

func (r EnvironmentRecipe) SelectImage() EnvironmentRecipe {
	if r.ImageKey != "" {
		r.Key = r.ImageKey
		r.PublicPackages = false
	}
	return r
}

// LockedNode reports a recipe that prepares a Node package manager's project lock.
func (r *EnvironmentRecipe) LockedNode() bool {
	return r != nil && r.LockFile != "" && (r.Backend == "npm" || r.Backend == "pnpm" || r.Backend == "yarn")
}

func (r *EnvironmentRecipe) LockedNPM() bool {
	return r != nil && r.Backend == "npm" && r.LockFile != ""
}

// NeedsNodePackageLocks reports whether the recipe needs the pnpm or Yarn installer.
func (r *EnvironmentRecipe) NeedsNodePackageLocks() bool {
	return r.LockedNode() && !r.LockedNPM()
}

func (r *EnvironmentRecipe) allowsNodeTarget(t ExecutionTarget) bool {
	return r == nil || r.NodeLayerTargets == nil || slices.ContainsFunc(r.NodeLayerTargets, func(n ExecutionTarget) bool {
		return (t.OS == "" || n.OS == t.OS) && (t.Arch == "" || n.Arch == t.Arch)
	})
}

type ExtensionBaseline struct {
	Input     string  `json:"input" yaml:"input"`
	Output    string  `json:"output" yaml:"output"`
	Measure   string  `json:"measure" yaml:"measure"`
	Absolute  float64 `json:"absolute,omitempty" yaml:"absolute,omitempty"`
	Relative  float64 `json:"relative,omitempty" yaml:"relative,omitempty"`
	Native    string  `json:"native" yaml:"native"`
	Variation string  `json:"variation" yaml:"variation"`
}

type QualityMeasurement struct {
	Reference      string   `json:"reference" yaml:"reference"`
	Value          *float64 `json:"value" yaml:"value"`
	ReferenceValue *float64 `json:"reference_value" yaml:"reference_value"`
	MarginOfError  *float64 `json:"margin_of_error" yaml:"margin_of_error"`
}

type WorkReference struct {
	InputShape string  `json:"input_shape" yaml:"input_shape"`
	Unit       string  `json:"unit" yaml:"unit"`
	Units      float64 `json:"units" yaml:"units"`
}

type ExtensionRegistration struct {
	OK       bool     `json:"ok"`
	Warnings []string `json:"warnings,omitempty"`
}

// EnvironmentImage is a verified environment image one machine built and
// published for others of the same OS, architecture and platform. Tree is
// the SHA-256 of the image's canonical tar, which identifies the built
// result; Archive holds that tar compressed. Marker is the builder's
// completion record, opaque to the queue. A record without an archive is a
// want: the machines in WantedBy needed the image and found none.
type EnvironmentImage struct {
	Archive FileRef         `json:"archive,omitzero"`
	Tree    string          `json:"tree,omitempty"`
	Marker  json.RawMessage `json:"marker,omitempty"`

	WantedBy []string `json:"wanted_by,omitempty"`
}

func (i EnvironmentImage) Published() bool { return i.Archive.SizeBytes > 0 }

// EffectiveClass resolves the legacy class alias and the submission default.
func (s Spec) EffectiveClass() string {
	return cmp.Or(s.Class, s.Priority, "experiment")
}
