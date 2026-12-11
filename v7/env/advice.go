package env

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"mycelium/v7/contract"
)

// The read-only advice behind `myce spec check --resolve` and
// `myce portability`, in r6.77's JSON shapes, answered from live inventory.
// Production approval names a machine kind, never a host (MY-19, MY-51).

type resolveRequest struct {
	SourceUnverified   bool                `json:"source_unverified,omitempty"`
	UnstagedInputs     []string            `json:"unstaged_inputs,omitempty"`
	InspectNAS         bool                `json:"inspect_nas,omitempty"`
	Recipe             *contract.Extension `json:"recipe,omitempty"`
	Spec               contract.Spec       `json:"spec"`
	RequirementReasons map[string]string   `json:"requirement_reasons,omitempty"`
}

// ResolveReport is the /api/resolve body.
type ResolveReport struct {
	Hold       *contract.Hold   `json:"hold,omitempty"`
	ObservedAt time.Time        `json:"observed_at"`
	Resolved   []string         `json:"resolved"`
	Targets    []ResolveTarget  `json:"targets"`
	Findings   []ResolveFinding `json:"findings"`
	Notes      []string         `json:"notes"`
}

type ResolveTarget struct {
	Machine   string                   `json:"machine"`
	Target    contract.ExecutionTarget `json:"target"`
	Freshness string                   `json:"freshness"`
	Eligible  bool                     `json:"eligible"`
	Reason    string                   `json:"reason"`
}

// ResolveFinding names the field, the side that can't see or run it, and a fix.
type ResolveFinding struct {
	Field   string `json:"field"`
	Side    string `json:"side"`
	Problem string `json:"problem"`
	Fix     string `json:"fix"`
}

func decode(body []byte, v any) error {
	if err := json.Unmarshal(body, v); err != nil {
		return &contract.APIError{Status: 400, Code: contract.CodeRequestInvalid, Message: "request body is not valid JSON"}
	}
	return nil
}

// Resolve answers which machines could run a spec now, and why not.
func Resolve(_ context.Context, body []byte, v contract.View) (any, error) {
	var req resolveRequest
	if err := decode(body, &req); err != nil {
		return nil, err
	}
	report := ResolveReport{ObservedAt: v.At, Resolved: []string{}, Targets: []ResolveTarget{}, Findings: []ResolveFinding{}, Notes: []string{}}
	s := req.Spec
	if err := s.FoldAdvanced(req.RequirementReasons); err != nil {
		report.Findings = append(report.Findings, ResolveFinding{Field: "advanced", Side: "submitter", Problem: err.Error(), Fix: "correct the advanced section"})
		return report, nil
	}
	if req.SourceUnverified {
		report.Notes = append(report.Notes, "source not verified locally; the frozen source is checked at submission")
	}
	for _, in := range req.UnstagedInputs {
		report.Findings = append(report.Findings, ResolveFinding{Field: "inputs." + in, Side: "submitter", Problem: "input is not readable here", Fix: "create the file or correct its path"})
	}
	variants, err := Variants(s, extensionFor(s, req.Recipe, v))
	if err != nil {
		report.Findings = append(report.Findings, finding(err))
	}
	for _, m := range v.Machines {
		listed := false
		for _, vt := range variants {
			if !offers(m, vt.Target) {
				continue
			}
			ok, why := fits(m, vt, s)
			t := concrete(vt.Target, m)
			report.Targets = append(report.Targets, ResolveTarget{Machine: m.ID, Target: t, Freshness: freshness(m), Eligible: ok, Reason: why})
			listed = true
			if ok {
				report.Resolved = append(report.Resolved, m.ID+" "+t.OS+"/"+t.Arch+"/"+t.Platform)
			}
		}
		if !listed && len(variants) > 0 {
			report.Targets = append(report.Targets, ResolveTarget{Machine: m.ID, Target: concrete(variants[0].Target, m), Freshness: freshness(m),
				Reason: "no variant for this machine's OS, architecture and devices"})
		}
	}
	if len(report.Resolved) == 0 {
		report.Hold = &contract.Hold{Kind: contract.ReasonCantRunAnywhere, Owner: contract.OwnerYou, Reason: "no machine in the fleet can run this spec now",
			Clears: "a machine with a fitting variant joins, or the spec is relaxed", Next: "read targets[].reason; add a variant or relax a requirement"}
	}
	return report, nil
}

func finding(err error) ResolveFinding {
	f := ResolveFinding{Field: "spec", Side: "submitter", Problem: err.Error(), Fix: "correct the spec"}
	var api *contract.APIError
	if errors.As(err, &api) {
		f.Problem = api.Code + ": " + api.Message
	}
	return f
}

// extensionFor is the extension a spec names: the request's own recipe
// (checked as registration would), else the registered one by digest or
// name@version.
func extensionFor(s contract.Spec, recipe *contract.Extension, v contract.View) *contract.Extension {
	if recipe != nil {
		if x, err := Register(*recipe); err == nil {
			return &x
		}
		return recipe
	}
	if s.Extension == "" && s.ExtensionDigest == "" {
		return nil
	}
	for i, x := range v.Extensions {
		if x.Digest == s.ExtensionDigest || s.ExtensionDigest == "" && x.Name+"@"+x.Version == s.Extension {
			return &v.Extensions[i]
		}
	}
	return nil
}

func freshness(m contract.MachineView) string {
	switch {
	case m.Fresh:
		return "fresh"
	case m.Silent:
		return "silent"
	}
	return "stale"
}

// offers: the machine is of the target's OS and architecture and has its
// platform (every machine has cpu).
func offers(m contract.MachineView, t contract.ExecutionTarget) bool {
	_, ok := m.Inventory.Lane(t)
	return ok
}

// concrete fills a wildcard target from the machine.
func concrete(t contract.ExecutionTarget, m contract.MachineView) contract.ExecutionTarget {
	return t.On(m.Inventory.KindFor(t))
}

// fits applies the hard facts a machine can veto statically.
func fits(m contract.MachineView, v contract.Variant, s contract.Spec) (bool, string) {
	lane, offers := m.Inventory.Lane(v.Target)
	k := lane.Kind
	var capacities []uint64
	pin := "" // a pinned device, as the planner reads it (core: Variant.PinDevice)
	if s.RequirementReasons["device"] != "" && s.Needs.GPU != nil && len(s.Needs.GPU.Devices) == 1 {
		pin = s.Needs.GPU.Devices[0]
	}
	for _, d := range m.Inventory.Devices {
		if lane.DeviceFor(v, d, pin) && d.Fault == "" && m.DevicesOff[d.ID] == "" {
			capacities = append(capacities, d.MemoryBytes)
		}
	}
	unified := k.MemoryLayout == "unified"
	hostNeed, deviceNeed := v.DeclaredMemory(k.MemoryLayout)
	width, _ := contract.DeviceWidth(capacities, deviceNeed, v.Shardable && !unified)
	switch {
	case pin != "" && v.Target.Platform != "cpu" && len(capacities) == 0:
		return false, "no usable device " + pin
	case !offers:
		k = m.Inventory.Kind
		return false, "variant targets " + v.Target.OS + "/" + v.Target.Arch + "; machine is " + k.OS + "/" + k.Arch
	case !v.AllowsNodeTarget(v.Target.On(k)):
		return false, "the locked Pixi Node layer does not cover this OS and architecture"
	case v.Target.Platform != "cpu" && len(capacities) == 0:
		return false, "no " + v.Target.Platform + " device"
	case v.ProjectNPM() && !lane.SupportsReadOnlyCache():
		return false, "the execution target cannot protect a read-only npm cache"
	case v.UsesLockedNPM() && !m.Inventory.ProjectNPM:
		return false, "waiting for a worker that supports the locked npm cache"
	case !lane.Allows(v):
		return false, "execution target supports plain confined commands only"
	case m.Off != "":
		return false, "machine is off: " + m.Off
	case m.Silent:
		return false, "machine missed its check-ins"
	case len(s.AllowedMachines) > 0 && !slices.Contains(s.AllowedMachines, m.ID) || slices.Contains(s.ExcludedMachines, m.ID):
		return false, "excluded by the job's machine list"
	case v.MinHostBytes > m.Inventory.RAMBytes:
		return false, fmt.Sprintf("needs %.1f GB RAM; machine has %.1f", gbOf(v.MinHostBytes), gbOf(m.Inventory.RAMBytes))
	case unified && hostNeed > m.Inventory.RAMBytes:
		return false, fmt.Sprintf("needs %.1f GiB unified RAM; machine has %.1f GiB", gbOf(hostNeed), gbOf(m.Inventory.RAMBytes))
	case v.Cards > 0 && width == 0:
		return false, fmt.Sprintf("no usable card set fits %.1f GiB of device memory", gbOf(deviceNeed))
	case v.MinCPUCores > m.Inventory.LogicalCPUs:
		return false, fmt.Sprintf("needs %d cores; machine has %d", v.MinCPUCores, m.Inventory.LogicalCPUs)
	}
	if v.Isolation == "sandboxed" && len(lane.Sandbox) == 0 {
		return false, "no sandbox on this machine"
	}
	var unchecked []string
	for _, tool := range v.Tools {
		if slices.Contains(lane.Tools, tool) {
			continue
		}
		if slices.Contains(lane.ToolsAsked, tool) {
			return false, tool + " missing from this execution target's PATH"
		}
		unchecked = append(unchecked, tool)
	}
	if len(unchecked) > 0 {
		return true, "eligible; tools verified after submission: " + strings.Join(unchecked, ", ")
	}
	return true, "eligible"
}

func gbOf(b uint64) float64 { return float64(b) / (1 << 30) }

// ---- Portability ---------------------------------------------------------

type portabilityRequest struct {
	SourceUnverified   bool                `json:"source_unverified,omitempty"`
	Project            string              `json:"project,omitempty"`
	Extension          string              `json:"extension,omitempty"`
	Recipe             *contract.Extension `json:"recipe,omitempty"`
	Spec               *contract.Spec      `json:"spec,omitempty"`
	RequirementReasons map[string]string   `json:"requirement_reasons,omitempty"`
}

// PortabilityReport is the /api/portability body.
type PortabilityReport struct {
	ObservedAt   time.Time                `json:"observed_at"`
	Inventory    string                   `json:"inventory"`
	Requirements []PortabilityRequirement `json:"requirements"`
	Targets      []PortabilityTarget      `json:"targets"`
	Notes        []string                 `json:"notes"`
}

type PortabilityRequirement struct {
	Constraint   string `json:"constraint"`
	ReasonSource string `json:"reason_source"`
	Reason       string `json:"reason"` // the reason's category; authored prose stays in the source
}

type PortabilityTarget struct {
	Parity       string                   `json:"parity,omitempty"`
	Target       contract.ExecutionTarget `json:"target"`
	Observed     bool                     `json:"observed"`
	Declared     bool                     `json:"declared"`
	Runtime      string                   `json:"runtime"`
	Needs        *PortabilityResources    `json:"needs,omitempty"`
	Environments []PortabilityEnvironment `json:"environments"`
	Hosts        []PortabilityHost        `json:"hosts"`
	Actions      []string                 `json:"actions"`
}

type PortabilityResources struct {
	CPUCores        int     `json:"cpu_cores"`
	MemoryGB        float64 `json:"memory_gb"`
	HostMemoryGB    float64 `json:"host_memory_gb"`
	AutomaticMemory bool    `json:"automatic_memory"`
}

type PortabilityEnvironment struct {
	Name         string `json:"name"`
	Backend      string `json:"backend"`
	Key          string `json:"key,omitempty"`
	Inputs       string `json:"inputs"`
	LockCoverage string `json:"lock_coverage"`
}

// PortabilityHost names a host by an opaque ordinal, never its identity.
type PortabilityHost struct {
	Host                    string            `json:"host"`
	LastSeen                time.Time         `json:"last_seen"`
	Freshness               string            `json:"freshness"`
	LogicalCPUs             int               `json:"logical_cpus"`
	FreeCPUCores            int               `json:"free_cpu_cores"`
	AcceleratorMemoryGB     float64           `json:"accelerator_memory_gb"`
	FreeAcceleratorMemoryGB float64           `json:"free_accelerator_memory_gb"`
	Prepared                string            `json:"prepared"`
	Builds                  map[string]string `json:"builds"`
	Qualification           string            `json:"qualification"`
	Admission               string            `json:"admission"`
}

// Portability says, per machine kind, whether a spec or extension runs
// there, what each host still has to prepare, and the next action.
func Portability(_ context.Context, body []byte, v contract.View) (any, error) {
	var req portabilityRequest
	if err := decode(body, &req); err != nil {
		return nil, err
	}
	report := PortabilityReport{ObservedAt: v.At, Inventory: fmt.Sprintf("%d machines", len(v.Machines)), Requirements: []PortabilityRequirement{}, Targets: []PortabilityTarget{}, Notes: []string{}}
	var s contract.Spec
	if req.Spec != nil {
		s = *req.Spec
	} else {
		s.Extension = req.Extension
	}
	if err := s.FoldAdvanced(req.RequirementReasons); err != nil {
		return nil, &contract.APIError{Status: 400, Code: "job_placement_invalid", Message: err.Error()}
	}
	reasons := maps.Clone(s.RequirementReasons)
	maps.Copy(reasons, req.RequirementReasons)
	for _, k := range slices.Sorted(maps.Keys(reasons)) {
		category, _, _ := strings.Cut(reasons[k], ":")
		report.Requirements = append(report.Requirements, PortabilityRequirement{Constraint: k, ReasonSource: "spec", Reason: strings.TrimSpace(category)})
	}
	x := extensionFor(s, req.Recipe, v)
	if (s.Extension != "" || req.Recipe != nil) && x == nil {
		return nil, &contract.APIError{Status: 404, Code: "extension_unknown", Message: "extension " + s.Extension + " is not registered"}
	}
	variants, err := Variants(s, x)
	if err != nil {
		return nil, err
	}
	if req.SourceUnverified {
		report.Notes = append(report.Notes, "source not verified locally; the frozen source is checked at submission")
	}
	for _, vt := range variants {
		pt := PortabilityTarget{Target: vt.Target, Declared: vt.Target.OS != "" || len(s.Targets) > 0, Runtime: "native", Environments: []PortabilityEnvironment{}, Hosts: []PortabilityHost{}, Actions: []string{}}
		if x != nil && x.ProductionParityRequired {
			pt.Parity = "production needs approval for this machine kind (myce parity add)"
		}
		n := s.Needs
		pt.Needs = &PortabilityResources{CPUCores: vt.CPUCores, MemoryGB: gbOf(vt.FirstRunDevice), HostMemoryGB: gbOf(vt.FirstRunHost), AutomaticMemory: n.Memory == "auto"}
		if r := vt.Environment; r != nil {
			pt.Environments = append(pt.Environments, PortabilityEnvironment{Name: r.Environment, Backend: backend(r.Backend), Key: r.Key, Inputs: "bundled", LockCoverage: "exact lock"})
		}
		for i, m := range v.Machines {
			if !offers(m, vt.Target) {
				continue
			}
			ok, why := fits(m, vt, s)
			pt.Observed = true
			h := PortabilityHost{Host: fmt.Sprintf("host-%d", i+1), LastSeen: m.Sample.At, Freshness: freshness(m), LogicalCPUs: m.Inventory.LogicalCPUs,
				FreeCPUCores: int(m.Sample.FreeCPUs), Builds: map[string]string{}, Prepared: "nothing to prepare", Qualification: "not needed", Admission: why}
			for _, d := range m.Inventory.Devices {
				if d.Platform == vt.Target.Platform {
					h.AcceleratorMemoryGB += gbOf(d.MemoryBytes)
				}
			}
			for _, p := range m.Sample.Pools {
				if p.Name != "ram" && slices.ContainsFunc(m.Inventory.Devices, func(d contract.Device) bool { return d.ID == p.Name && d.Platform == vt.Target.Platform }) {
					h.FreeAcceleratorMemoryGB += gbOf(p.FreeBytes)
				}
			}
			if r := vt.Environment; r != nil {
				h.Prepared, h.Builds[r.Key] = "builds on first use", "absent"
				if slices.Contains(m.Ready, r.Key) {
					h.Prepared, h.Builds[r.Key] = "ready", "ready"
				}
			}
			if vt.Extension != "" {
				h.Qualification = "checks on first use"
				if slices.Contains(m.Ready, contract.ReadyKey(vt)) {
					h.Qualification = "qualified"
				}
			}
			if !ok {
				h.Admission = "refused: " + why
			}
			pt.Hosts = append(pt.Hosts, h)
		}
		if !pt.Observed {
			pt.Actions = append(pt.Actions, "no machine of this kind is in the fleet; join one or run another variant")
		} else if !slices.ContainsFunc(pt.Hosts, func(h PortabilityHost) bool { return !strings.HasPrefix(h.Admission, "refused") }) {
			pt.Actions = append(pt.Actions, "every machine of this kind refuses it now; read hosts[].admission")
		}
		report.Targets = append(report.Targets, pt)
	}
	return report, nil
}

func backend(b string) string {
	if b == "" {
		return "uv"
	}
	return b
}

var (
	_ contract.AdviceFunc = Resolve
	_ contract.AdviceFunc = Portability
)
