package myce

import (
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"time"
)

// Advanced holds the job settings a typical agent never changes (MY-54). Each
// has a good default; set one only when the work needs it. Authors write them
// under `advanced:`. The stored and wire spec keeps these values in their flat
// fields so the previous release reads them during a rolling upgrade (MY-42);
// FoldAdvanced moves authored values there.
type Advanced struct {
	CheckpointPolicy string `json:"checkpoint,omitempty" yaml:"checkpoint,omitempty"`
	WorkerData       string `json:"worker_data,omitempty" yaml:"worker_data,omitempty"`
	// AllowCPUFallback lets GPU work run on a CPU target when no GPU target
	// fits it at placement time. Default false: GPU work waits for a GPU.
	AllowCPUFallback bool `json:"allow_cpu_fallback,omitempty" yaml:"allow_cpu_fallback,omitempty"`
	// Exclusive asks for the job's machine alone (single-path item 13).
	// "device" keeps each attempt's whole accelerator card: no other attempt
	// joins it, and it never joins a card another attempt holds. "host" keeps
	// the whole host: the job starts only on a host nothing else holds, nothing
	// is admitted beside it, and a job that can run on one host only holds
	// that host while it waits. Default: measured single-card work may share
	// a card (#538).
	Exclusive string `json:"exclusive,omitempty" yaml:"exclusive,omitempty"`
	// ExclusiveDevice is the previous spelling of exclusive: device, accepted
	// for one release.
	ExclusiveDevice bool `json:"exclusive_device,omitempty" yaml:"exclusive_device,omitempty"`

	// Resume and preemption.
	Resumable           bool                 `json:"resumable,omitempty" yaml:"resumable,omitempty"`
	ResumeCompatibility *ResumeCompatibility `json:"resume_compatibility,omitempty" yaml:"resume_compatibility,omitempty"`
	Preemptible         bool                 `json:"preemptible,omitempty" yaml:"preemptible,omitempty"`

	// Isolation.
	Isolation string `json:"isolation,omitempty" yaml:"isolation,omitempty"`
	Reason    string `json:"reason,omitempty" yaml:"reason,omitempty"`

	// Time limits and start windows.
	WallTime        string     `json:"wall_time,omitempty" yaml:"wall_time,omitempty"`
	GiveUpAt        *time.Time `json:"give_up_at,omitempty" yaml:"give_up_at,omitempty"`
	ExpectedMinutes float64    `json:"expected_minutes,omitempty" yaml:"expected_minutes,omitempty"`
	StartBy         *time.Time `json:"start_by,omitempty" yaml:"start_by,omitempty"`
	StartWindow     string     `json:"start_window,omitempty" yaml:"start_window,omitempty"`

	// Disk and memory hints.
	Disk          *DiskNeeds `json:"disk,omitempty" yaml:"disk,omitempty"`
	SizeHint      SizeHint   `json:"size_hint,omitempty" yaml:"size_hint,omitempty"`
	MemoryLimitGB *float64   `json:"memory_limit_gb,omitempty" yaml:"memory_limit_gb,omitempty"`

	// Placement exceptions. Mycelium places work; pins are situational (MY-31).
	// Pin is the one way to require a machine. The host lists and the
	// requirement_reasons keys host, device and target are deprecated and still
	// sent unchanged (single-path item 9, stage 1).
	Pin                *Pin              `json:"pin,omitempty" yaml:"pin,omitempty"`
	AllowedMachines    []string          `json:"allowed_machines,omitempty" yaml:"allowed_machines,omitempty"`
	ExcludedMachines   []string          `json:"excluded_machines,omitempty" yaml:"excluded_machines,omitempty"`
	RequirementReasons map[string]string `json:"requirement_reasons,omitempty" yaml:"requirement_reasons,omitempty"`
	Portable           bool              `json:"portable,omitempty" yaml:"portable,omitempty"`
	RequireTarget      bool              `json:"require_target,omitempty" yaml:"require_target,omitempty"`

	// Results, logs and failure evidence.
	OutputDelivery string          `json:"output_delivery,omitempty" yaml:"output_delivery,omitempty"`
	Logs           string          `json:"logs,omitempty" yaml:"logs,omitempty"`
	KeepOnFailure  []KeepFile      `json:"keep_on_failure,omitempty" yaml:"keep_on_failure,omitempty"`
	Diagnostics    *DiagnosticSpec `json:"diagnostics,omitempty" yaml:"diagnostics,omitempty"`
}

func advancedKeys() []string {
	t := reflect.TypeOf(Advanced{})
	keys := make([]string, 0, t.NumField())
	for i := range t.NumField() {
		keys = append(keys, strings.Split(t.Field(i).Tag.Get("json"), ",")[0])
	}
	return keys
}

// AdvancedKeys lists the advanced field names, for authoring tools.
func AdvancedKeys() []string { return advancedKeys() }

// FoldAdvanced moves authored `advanced:` values onto the flat spec fields and
// clears Advanced. It returns the advanced fields this spec still sets at top
// level, which authoring tools report as deprecated. A field set in both
// places with different values is refused. Folding twice is harmless.
func (s *Spec) FoldAdvanced() ([]string, error) { return s.foldAdvanced(nil) }

// foldAdvanced also checks a pin against requirement reasons a read-only
// request sends beside the spec.
func (s *Spec) foldAdvanced(extraReasons map[string]string) ([]string, error) {
	flat := reflect.ValueOf(s).Elem()
	var nested reflect.Value
	if s.Advanced != nil {
		nested = reflect.ValueOf(s.Advanced).Elem()
	}
	t := reflect.TypeOf(Advanced{})
	var deprecated []string
	var pin *Pin
	for i := range t.NumField() {
		field := t.Field(i)
		key := strings.Split(field.Tag.Get("json"), ",")[0]
		if field.Name == "Pin" {
			if nested.IsValid() {
				pin = s.Advanced.Pin
			}
			continue
		}
		target := flat.FieldByName(field.Name)
		if field.Name != "AllowCPUFallback" && field.Name != "Exclusive" && field.Name != "ExclusiveDevice" && field.Name != "WorkerData" && field.Name != "CheckpointPolicy" && !target.IsZero() {
			deprecated = append(deprecated, key)
		}
		if !nested.IsValid() {
			continue
		}
		value := nested.Field(i)
		if value.IsZero() {
			continue
		}
		if !target.IsZero() && !reflect.DeepEqual(target.Interface(), value.Interface()) {
			return nil, rejectFieldRule("job_spec_invalid", fmt.Errorf("%s is set at top level and under advanced with different values; keep only advanced.%s", key, key))
		}
		target.Set(value)
	}
	s.Advanced = nil
	if err := s.foldExclusive(); err != nil {
		return nil, rejectFieldRule("job_spec_invalid", err)
	}
	if pin != nil {
		if err := s.lowerPin(*pin, extraReasons); err != nil {
			return nil, rejectFieldRule("job_placement_invalid", err)
		}
	}
	return deprecated, nil
}

// AdvancedStatus is the read-side view: the advanced values this job sets,
// or nil when every one keeps its default. Bulky diagnostic payloads and raw
// requirement text keep their existing status fields and redaction.
// Status reads run for every listed job, so this copies fields directly and
// allocates only for a job that changed a setting.
func AdvancedStatus(s *Spec) *Advanced {
	logs := s.Logs
	if logs == "keep" {
		logs = "" // The default.
	}
	if s.CheckpointPolicy == "" && s.WorkerData == "" && !s.AllowCPUFallback && !s.ExclusiveDevice && s.Exclusive == "" && !s.Resumable && !s.Preemptible && s.Isolation == "" && s.Reason == "" && s.WallTime == "" && s.GiveUpAt == nil && s.ExpectedMinutes == 0 && s.StartBy == nil && s.StartWindow == "" && len(s.AllowedMachines) == 0 && len(s.ExcludedMachines) == 0 && !s.Portable && !s.RequireTarget && s.OutputDelivery == "" && logs == "" {
		return nil
	}
	return &Advanced{CheckpointPolicy: s.CheckpointPolicy, WorkerData: s.WorkerData, AllowCPUFallback: s.AllowCPUFallback, Exclusive: s.exclusive(), ExclusiveDevice: s.ExclusiveDevice, Resumable: s.Resumable, Preemptible: s.Preemptible, Isolation: s.Isolation, Reason: s.Reason, WallTime: s.WallTime, GiveUpAt: s.GiveUpAt, ExpectedMinutes: s.ExpectedMinutes, StartBy: s.StartBy, StartWindow: s.StartWindow, AllowedMachines: s.AllowedMachines, ExcludedMachines: s.ExcludedMachines, Portable: s.Portable, RequireTarget: s.RequireTarget, OutputDelivery: s.OutputDelivery, Logs: logs}
}

// foldExclusive keeps one release's wire form: exclusive: device travels and
// is stored as exclusive_device, exactly as the previous release reads it, and
// only host uses the new field. A previous-release queue refuses exclusive as
// an unknown field rather than ignoring a whole-host request.
func (s *Spec) foldExclusive() error {
	switch s.Exclusive {
	case "", exclusiveHost:
	case exclusiveDevice:
		s.Exclusive, s.ExclusiveDevice = "", true
	default:
		return fmt.Errorf("advanced.exclusive must be %s or %s", exclusiveDevice, exclusiveHost)
	}
	if s.Exclusive == exclusiveHost && s.ExclusiveDevice {
		return errors.New("advanced.exclusive: host already keeps every card; drop exclusive_device")
	}
	return nil
}

const (
	exclusiveDevice = "device"
	exclusiveHost   = "host"
)

// exclusive is the job's advanced.exclusive value, whichever spelling set it.
func (s Spec) exclusive() string {
	if s.ExclusiveDevice {
		return exclusiveDevice
	}
	return s.Exclusive
}

// cpuFallback reports the MY-54 opt-in for plain GPU work. Extension work runs
// only on its declared variants; a CPU variant is how it runs on CPU.
func (s Spec) cpuFallback() bool {
	return s.AllowCPUFallback && !s.Needs.cpuOnly() && !s.extensionJob() && !s.hardBackendPin(s.Needs.Platform.Required)
}

// platformFits is the structural backend test for one target. GPU work never
// runs on a CPU target unless it opted in with advanced.allow_cpu_fallback.
func (s Spec) platformFits(gpu string) bool {
	if s.Needs.cpuOnly() {
		return true
	}
	if gpu == "cpu" {
		return s.cpuFallback()
	}
	return len(s.Needs.Platform.Required) == 0 || slices.Contains(s.Needs.Platform.Required, gpu)
}

// backendAllows is the required-backend list test used by wait diagnostics,
// which also admits the CPU target of opted-in fallback work.
func (s Spec) backendAllows(gpu string) bool {
	return len(s.Needs.Platform.Required) == 0 || slices.Contains(s.Needs.Platform.Required, gpu) || gpu == "cpu" && s.cpuFallback()
}

func validateCPUFallback(s Spec) error {
	if !s.AllowCPUFallback {
		return nil
	}
	switch {
	case s.extensionJob():
		return errors.New("advanced.allow_cpu_fallback applies to plain commands; extension work runs on CPU through a declared cpu variant")
	case s.Needs.MinDeviceMemoryGB > 0:
		return errors.New("advanced.allow_cpu_fallback cannot accompany a hard device memory minimum")
	case s.Needs.GPU != nil && s.Needs.GPU.Devices != nil:
		return errors.New("advanced.allow_cpu_fallback cannot accompany a needs.gpu.devices pin")
	}
	return nil
}

// cpuFallbackCandidate lowers GPU work to the CPU reservation vector for one
// CPU target, keeping the authored needs so a requeue tries a GPU again.
func cpuFallbackCandidate(j *Job, m *Machine) *Job {
	copy := *j
	authored := j.Spec.Needs
	copy.CPUFallbackFrom = &authored
	copy.Spec.Needs.GPU = nil
	copy.Spec.Needs.Platform = Platform{Required: []string{"cpu"}}
	if normalizeResources(&copy.Spec) != nil {
		return nil
	}
	return &copy
}

// restoreCPUFallback returns a requeued fallback job to its authored GPU needs.
func restoreCPUFallback(j *Job) {
	if j.CPUFallbackFrom != nil {
		j.Spec.Needs = *j.CPUFallbackFrom
		j.CPUFallbackFrom = nil
	}
}

// A CPU target takes opted-in GPU work only while no GPU target fits it now.
func (q *Queue) gpuTargetFits(j *Job, scans ...*placementScan) bool {
	for _, m := range q.planningMachines(scans...) {
		if m.GPU == "cpu" || m.Gone || m.Leaving || !q.jobAllowsMachine(j, m.ID) {
			continue
		}
		if q.fitsResources(j, m, m.FreeMemoryGB) {
			return true
		}
	}
	return false
}
