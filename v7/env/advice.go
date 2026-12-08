package env

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"reflect"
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
	if err := foldSpec(&s, req.RequirementReasons); err != nil {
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
	k := m.Inventory.Kind
	if t.OS != "" && t.OS != k.OS || t.Arch != "" && t.Arch != k.Arch {
		return false
	}
	return t.Platform == "cpu" || slices.ContainsFunc(m.Inventory.Devices, func(d contract.Device) bool { return d.Platform == t.Platform })
}

// concrete fills a wildcard target from the machine.
func concrete(t contract.ExecutionTarget, m contract.MachineView) contract.ExecutionTarget {
	if t.OS == "" {
		t.OS = m.Inventory.Kind.OS
	}
	if t.Arch == "" {
		t.Arch = m.Inventory.Kind.Arch
	}
	return t
}

// fits applies the hard facts a machine can veto statically.
func fits(m contract.MachineView, v contract.Variant, s contract.Spec) (bool, string) {
	k := m.Inventory.Kind
	var device uint64
	cards := 0
	for _, d := range m.Inventory.Devices {
		if d.Platform == v.Target.Platform && d.Fault == "" && m.DevicesOff[d.ID] == "" {
			cards++
			device = max(device, d.MemoryBytes)
		}
	}
	switch {
	case v.Target.OS != "" && v.Target.OS != k.OS || v.Target.Arch != "" && v.Target.Arch != k.Arch:
		return false, "variant targets " + v.Target.OS + "/" + v.Target.Arch + "; machine is " + k.OS + "/" + k.Arch
	case v.Target.Platform != "cpu" && cards < max(1, v.Cards):
		return false, "no " + v.Target.Platform + " device"
	case m.Off != "":
		return false, "machine is off: " + m.Off
	case m.Silent:
		return false, "machine missed its check-ins"
	case len(s.AllowedMachines) > 0 && !slices.Contains(s.AllowedMachines, m.ID) || slices.Contains(s.ExcludedMachines, m.ID):
		return false, "excluded by the job's machine list"
	case v.MinHostBytes > m.Inventory.RAMBytes:
		return false, fmt.Sprintf("needs %.1f GB RAM; machine has %.1f", gbOf(v.MinHostBytes), gbOf(m.Inventory.RAMBytes))
	case v.MinDeviceBytes > 0 && v.MinDeviceBytes > device:
		return false, fmt.Sprintf("needs %.1f GB device memory; largest card has %.1f", gbOf(v.MinDeviceBytes), gbOf(device))
	case v.MinCPUCores > m.Inventory.LogicalCPUs:
		return false, fmt.Sprintf("needs %d cores; machine has %d", v.MinCPUCores, m.Inventory.LogicalCPUs)
	}
	for _, tool := range v.Tools {
		if !slices.Contains(m.Inventory.Tools, tool) {
			return false, "missing tool " + tool
		}
	}
	if v.Isolation == "sandboxed" && len(m.Inventory.Sandbox) == 0 {
		return false, "no sandbox on this machine"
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
	if err := foldSpec(&s, req.RequirementReasons); err != nil {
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
				if slices.Contains(m.Ready, QualifiedKey(vt)) {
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

// QualifiedKey is how a machine reports a qualified extension variant in
// its Ready list.
func QualifiedKey(v contract.Variant) string {
	return "qualified:" + v.Extension + "/" + contract.VariantKey(v)
}

// foldSpec moves a request spec's advanced section onto its flat fields,
// with a pin lowered as at submission. Reasons sent beside the spec count
// as its own.
func foldSpec(s *contract.Spec, beside map[string]string) error {
	a := s.Advanced
	s.Advanced = nil
	if a == nil {
		return nil
	}
	flat, nested := reflect.ValueOf(s).Elem(), reflect.ValueOf(a).Elem()
	for i := range nested.NumField() {
		f := nested.Type().Field(i)
		dest := flat.FieldByName(f.Name)
		if value := nested.Field(i); dest.IsValid() && !value.IsZero() {
			if !dest.IsZero() && !reflect.DeepEqual(dest.Interface(), value.Interface()) {
				return fmt.Errorf("%s is set at top level and under advanced with different values", f.Name)
			}
			dest.Set(value)
		}
	}
	switch a.Exclusive {
	case "":
	case "device":
		s.ExclusiveDevice = true
	default:
		return errors.New("advanced.exclusive must be device")
	}
	if a.Pin == nil {
		return nil
	}
	p := *a.Pin
	kinds := map[string]string{"host": p.Host, "device": p.Device, "target": p.Target}
	var key string
	for k, val := range kinds {
		if val != "" {
			if key != "" {
				return errors.New("advanced.pin names exactly one of host, device or target")
			}
			key = k
		}
	}
	category, detail, _ := strings.Cut(strings.TrimSpace(p.Reason), ":")
	switch {
	case key == "":
		return errors.New("advanced.pin names exactly one of host, device or target")
	case strings.TrimSpace(detail) == "" || category != "architecture" && category != "data_residency":
		return errors.New(`advanced.pin.reason starts with "architecture:" or "data_residency:" and says why`)
	case s.RequirementReasons[key] != "" || beside[key] != "":
		return errors.New("advanced.pin." + key + " cannot be combined with requirement_reasons." + key)
	}
	switch key {
	case "host":
		s.AllowedMachines = []string{p.Host}
	case "device":
		g := contract.GPUSelection{}
		if s.Needs.GPU != nil {
			g = *s.Needs.GPU
		}
		g.Devices = []string{p.Device}
		s.Needs.GPU = &g
	case "target":
		parts := append(strings.Split(p.Target, "/"), "", "")
		s.Targets = []contract.ExecutionTarget{{OS: parts[0], Arch: parts[1], Platform: parts[2]}}
	}
	s.RequirementReasons = maps.Clone(s.RequirementReasons)
	if s.RequirementReasons == nil {
		s.RequirementReasons = map[string]string{}
	}
	s.RequirementReasons[key] = p.Reason
	return nil
}

var (
	_ contract.AdviceFunc = Resolve
	_ contract.AdviceFunc = Portability
)
