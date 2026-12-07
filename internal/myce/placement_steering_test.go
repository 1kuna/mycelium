package myce

import (
	"encoding/json"
	"fmt"
	"os"
	"reflect"
	"slices"
	"strings"
	"testing"
)

// steeringCase is one job shape for the paired placement test. legacy builds
// it the way main accepts it; pin, when set, builds the same requirement in
// the one authored form, which must give the same offers.
type steeringCase struct {
	name   string
	legacy func(*Spec)
	pin    func(*Spec)
}

const steeringReason = "architecture: exercises the selected physical target"

func steeringCases() []steeringCase {
	host := func(names ...string) func(*Spec) {
		return func(s *Spec) { s.AllowedMachines = names }
	}
	reasoned := func(key string, f func(*Spec)) func(*Spec) {
		return func(s *Spec) {
			f(s)
			s.RequirementReasons = map[string]string{key: steeringReason}
		}
	}
	exclude := func(s *Spec) { s.ExcludedMachines = []string{"a"} }
	excludeAll := func(s *Spec) { s.ExcludedMachines = []string{"a", "b", "c"} }
	target := func(t ExecutionTarget) func(*Spec) {
		return func(s *Spec) { s.Targets = []ExecutionTarget{t} }
	}
	darwin, cuda := target(ExecutionTarget{OS: "darwin", Arch: "arm64"}), target(ExecutionTarget{OS: "linux", Arch: "amd64", Platform: "cuda"})
	device := func(s *Spec) { s.Needs.GPU = &GPUSelection{Devices: []string{"7"}} }
	production := func(s *Spec) { s.Priority = "production" }
	return []steeringCase{
		{name: "free", legacy: func(*Spec) {}},
		{name: "prefer-host-b", legacy: host("b")},
		{name: "pin-host-b", legacy: reasoned("host", host("b")), pin: pinOf(Pin{Host: "b"})},
		{name: "pin-host-b-c", legacy: reasoned("host", host("b", "c"))},
		{name: "prefer-host-z", legacy: host("z")},
		{name: "pin-host-z", legacy: reasoned("host", host("z")), pin: pinOf(Pin{Host: "z"})},
		{name: "prefer-not-a", legacy: exclude},
		{name: "prefer-not-any", legacy: excludeAll},
		{name: "pin-not-any", legacy: reasoned("host", excludeAll)},
		{name: "pin-not-a", legacy: reasoned("host", exclude)},
		{name: "prefer-target-darwin", legacy: darwin},
		{name: "pin-target-darwin", legacy: reasoned("target", darwin), pin: pinOf(Pin{Target: "darwin/arm64"})},
		{name: "prefer-target-cuda", legacy: cuda},
		{name: "pin-target-cuda", legacy: reasoned("target", cuda), pin: pinOf(Pin{Target: "linux/amd64/cuda"})},
		{name: "prefer-device-7", legacy: device},
		{name: "pin-device-7", legacy: reasoned("device", device), pin: pinOf(Pin{Device: "7"})},
		{name: "needs-cuda", legacy: func(s *Spec) { s.Needs.Platform = Platform{Required: []string{"cuda"}} }},
		{name: "worker-local-host-b", legacy: func(s *Spec) { s.AllowedMachines, s.Run.Workdir = []string{"b"}, "/srv/data" }},
		{name: "production-parity-cuda", legacy: production},
		{name: "production-parity-cuda-prefer-a", legacy: func(s *Spec) { production(s); s.AllowedMachines = []string{"a"} }},
		{name: "production-parity-cuda-pin-b", legacy: func(s *Spec) { production(s); reasoned("host", host("b"))(s) },
			pin: func(s *Spec) { production(s); pinOf(Pin{Host: "b"})(s) }},
	}
}

func pinOf(p Pin) func(*Spec) {
	return func(s *Spec) {
		p.Reason = steeringReason
		s.Advanced = &Advanced{Pin: &p}
	}
}

// steeringOffers submits one job to a fresh fake-clock queue whose fleet has
// already checked in idle, then lets the machines check in in order and
// reports which one is offered the job, round by round.
func steeringOffers(t *testing.T, shape func(*Spec), order string) string {
	t.Helper()
	q, _ := fixture(t)
	fleet := map[string]Machine{
		"a": machine("a", "fake", "host-a"),
		"b": machine("b", "fake", "host-b"),
		"c": machine("c", "cuda", "host-c"),
	}
	for _, id := range []string{"a", "b", "c"} {
		check(t, q, fleet[id], nil)
	}
	s := spec("experiment")
	shape(&s)
	if s.Priority == "production" {
		q.s.ParityKinds = &parityKindStore{Projects: map[string]map[string][]ParityApproval{
			s.Project: {s.workType(): {{Kind: MachineKind{OS: "linux", Platform: "cuda"}}}},
		}}
	}
	if _, err := s.FoldAdvanced(); err != nil {
		return "refused: " + err.Error()
	}
	j, err := submitRetained(q, s)
	if err != nil {
		return "refused: " + err.Error()
	}
	var rounds []string
	for round := 0; round < 2; round++ {
		got := "-"
		for _, id := range order {
			if offered := assignedJob(check(t, q, fleet[string(id)], nil)); offered != nil && offered.ID == j.ID {
				got = string(id)
				break
			}
		}
		rounds = append(rounds, got)
		if got != "-" {
			break
		}
	}
	return strings.Join(rounds, ",")
}

// Captured on 81f871725, with host preferences updated for the MY-71
// planner. Hard constraints and their advanced.pin forms still agree.
var steeringExpectations = map[string]string{
	"free/abc":                            "a",
	"free/cba":                            "a",
	"prefer-host-b/abc":                   "a",
	"prefer-host-b/cba":                   "a",
	"pin-host-b/abc":                      "b",
	"pin-host-b/cba":                      "b",
	"pin-host-b-c/abc":                    "b",
	"pin-host-b-c/cba":                    "b",
	"prefer-host-z/abc":                   "a",
	"prefer-host-z/cba":                   "a",
	"pin-host-z/abc":                      "-,-",
	"pin-host-z/cba":                      "-,-",
	"prefer-not-a/abc":                    "a",
	"prefer-not-a/cba":                    "a",
	"prefer-not-any/abc":                  "a",
	"prefer-not-any/cba":                  "a",
	"pin-not-any/abc":                     "-,-",
	"pin-not-any/cba":                     "-,-",
	"pin-not-a/abc":                       "b",
	"pin-not-a/cba":                       "b",
	"prefer-target-darwin/abc":            "-,-",
	"prefer-target-darwin/cba":            "-,-",
	"pin-target-darwin/abc":               "-,-",
	"pin-target-darwin/cba":               "-,-",
	"prefer-target-cuda/abc":              "c",
	"prefer-target-cuda/cba":              "c",
	"pin-target-cuda/abc":                 "c",
	"pin-target-cuda/cba":                 "c",
	"prefer-device-7/abc":                 "a",
	"prefer-device-7/cba":                 "a",
	"pin-device-7/abc":                    "-,-",
	"pin-device-7/cba":                    "-,-",
	"needs-cuda/abc":                      "c",
	"needs-cuda/cba":                      "c",
	"worker-local-host-b/abc":             "b",
	"worker-local-host-b/cba":             "b",
	"production-parity-cuda/abc":          "c",
	"production-parity-cuda/cba":          "c",
	"production-parity-cuda-prefer-a/abc": "c",
	"production-parity-cuda-prefer-a/cba": "c",
	"production-parity-cuda-pin-b/abc":    "-,-",
	"production-parity-cuda-pin-b/cba":    "-,-",
}

func TestPlacementSteeringOffers(t *testing.T) {
	record := os.Getenv("MYCE_RECORD_STEERING") == "1"
	var lines []string
	for _, c := range steeringCases() {
		for _, order := range []string{"abc", "cba"} {
			key := c.name + "/" + order
			got := steeringOffers(t, c.legacy, order)
			if record {
				lines = append(lines, fmt.Sprintf("%q: %q,", key, got))
				continue
			}
			if want := steeringExpectations[key]; got != want {
				t.Errorf("%s: offers %q, expected %q", key, got, want)
			}
			if c.pin != nil {
				if got := steeringOffers(t, c.pin, order); got != steeringExpectations[key] {
					t.Errorf("%s with advanced.pin: offers %q, expected %q for the legacy form", key, got, steeringExpectations[key])
				}
			}
		}
	}
	if record {
		t.Log("\n" + strings.Join(lines, "\n"))
	}
}

// A pin is stored exactly as main's reasoned form, so every placement path,
// status reader and previous-release worker sees the same job.
func TestPinLowersToTheReasonedForm(t *testing.T) {
	for _, c := range steeringCases() {
		if c.pin == nil {
			continue
		}
		legacy, pinned := spec("experiment"), spec("experiment")
		c.legacy(&legacy)
		c.pin(&pinned)
		if _, err := pinned.FoldAdvanced(); err != nil {
			t.Fatal(c.name, err)
		}
		if !reflect.DeepEqual(legacy, pinned) {
			t.Errorf("%s: pin stored %+v, legacy form %+v", c.name, pinned, legacy)
		}
	}
}

// Resolve answers for a pinned spec as submission would: the pin's reason
// survives reasons the caller sends separately, so only the pin is eligible.
func TestResolveKeepsPinReason(t *testing.T) {
	q, _ := fixture(t)
	check(t, q, machine("a", "fake"), nil)
	s := projectSpec("test", false)
	pinOf(Pin{Host: "b"})(&s)
	req := ResolveRequest{Spec: s, RequirementReasons: map[string]string{"min_cpu_cores": "architecture: fixture"}}
	q.observeRead = func(string) {
		q.observeRead = nil
		check(t, q, machine("b", "fake"), nil)
	}
	if r, err := q.Resolve(req); err != nil || r.Hold == nil || len(r.Targets) != 1 || r.Targets[0].Machine != "a" {
		t.Fatalf("resolve used a worker that joined after capture: %+v, %v", r, err)
	}
	r, err := q.Resolve(req)
	if err != nil || r.Hold != nil || len(r.Targets) != 2 || slices.ContainsFunc(r.Targets, func(row ResolveTarget) bool {
		return row.Eligible != (row.Machine == "b")
	}) {
		t.Fatalf("resolve did not start on the newly captured pin: %+v, %v", r, err)
	}

	q, _ = fixture(t)
	e := fakeExtension(t)
	if err := q.AddExtension(e); err != nil {
		t.Fatal(err)
	}
	m := placementMachine("b", "separate", 32, 16, e)
	m.ExtensionFingerprint, m.ExtensionReports = "fixture", nil
	check(t, q, m, nil)
	work := Spec{Name: "adapter", Project: "test", Kind: "sample", AllowedMachines: []string{m.ID}}
	report := newExtensionReport(e, &m, "kind:sample")
	if err := q.update(func() error {
		// The queued check has matching identity but no compatible frozen variant.
		j := &Job{ID: "fixture-check", State: "queued", Queued: q.clock.Now(), Spec: work}
		j.Spec.ExtensionCheck = &ExtensionCheckRequest{Work: report.Work, Automatic: &report}
		q.putJob(j.ID, j)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	q.readPlan(t.Context())
	q.observeRead = func(string) {
		q.observeRead = nil
		if err := q.Cancel("fixture-check"); err != nil {
			t.Fatal(err)
		}
		q.readPlan(t.Context())
	}
	r, err = q.Resolve(ResolveRequest{Spec: work})
	if err != nil || !slices.ContainsFunc(r.Targets, func(row ResolveTarget) bool {
		return row.Machine == m.ID && row.Qualification == "qualifying" && strings.HasSuffix(row.Reason, ": no compatible workload variant runs here")
	}) {
		t.Fatalf("resolve lost its captured native check reason: %+v, %v", r.Targets, err)
	}
}

// pinLowering is what a pin case lowers to, in the shape testdata/pin_cases.json uses.
type pinLowering struct {
	AllowedMachines  []string          `json:"allowed_machines,omitempty"`
	ExcludedMachines []string          `json:"excluded_machines,omitempty"`
	Devices          []string          `json:"devices,omitempty"`
	Targets          []ExecutionTarget `json:"targets,omitempty"`
	Reasons          map[string]string `json:"requirement_reasons,omitempty"`
}

func mergeJSON(base, over map[string]any) {
	for k, v := range over {
		if sub, ok := v.(map[string]any); ok {
			if into, ok := base[k].(map[string]any); ok {
				mergeJSON(into, sub)
				continue
			}
		}
		base[k] = v
	}
}

// The shared table (also run by clients/python/tests/test_pin.py) sends each
// pin case through submission folding and resolve, with legacy reasons in the
// spec and sent beside it, and requires the same lowering or refusal.
func TestPinCasesAgreeAcrossPaths(t *testing.T) {
	raw, err := os.ReadFile("testdata/pin_cases.json")
	if err != nil {
		t.Fatal(err)
	}
	var table struct {
		Reason string `json:"reason"`
	}
	if err := json.Unmarshal(raw, &table); err != nil {
		t.Fatal(err)
	}
	var cases struct {
		Cases []struct {
			Name     string         `json:"name"`
			Spec     map[string]any `json:"spec"`
			Lowered  *pinLowering   `json:"lowered"`
			Eligible []string       `json:"eligible"`
			Error    string         `json:"error"`
		} `json:"cases"`
	}
	if err := json.Unmarshal([]byte(strings.ReplaceAll(string(raw), "$R", table.Reason)), &cases); err != nil {
		t.Fatal(err)
	}
	q, _ := fixture(t)
	for _, id := range []string{"a", "b"} {
		check(t, q, machine(id, "fake", "host-"+id), nil)
	}
	build := func(over map[string]any) Spec {
		var base map[string]any
		b, _ := json.Marshal(projectSpec("test", false))
		_ = json.Unmarshal(b, &base)
		mergeJSON(base, over)
		b, _ = json.Marshal(base)
		var s Spec
		if err := json.Unmarshal(b, &s); err != nil {
			t.Fatal(err)
		}
		return s
	}
	refused := func(path string, err error, want string) {
		if want == "" && err != nil || want != "" && (err == nil || !strings.Contains(err.Error(), want)) {
			t.Errorf("%s: error %v, want %q", path, err, want)
		}
	}
	for _, c := range cases.Cases {
		// Submission folding, as the CLI and the queue's submit do.
		s := build(c.Spec)
		_, err := s.FoldAdvanced()
		refused(c.Name+"/submit", err, c.Error)
		if err == nil && c.Lowered != nil {
			got := pinLowering{AllowedMachines: s.AllowedMachines, ExcludedMachines: s.ExcludedMachines, Targets: s.Targets, Reasons: s.RequirementReasons}
			if s.Needs.GPU != nil {
				got.Devices = s.Needs.GPU.Devices
			}
			if !reflect.DeepEqual(got, *c.Lowered) {
				t.Errorf("%s/submit: lowered %+v, want %+v", c.Name, got, *c.Lowered)
			}
		}
		// Resolve, with legacy reasons in the spec and then sent beside it.
		inSpec := build(c.Spec)
		beside := build(c.Spec)
		var reasons map[string]string
		reasons, beside.RequirementReasons = beside.RequirementReasons, nil
		if beside.Advanced != nil && beside.Advanced.RequirementReasons != nil {
			reasons, beside.Advanced.RequirementReasons = beside.Advanced.RequirementReasons, nil
		}
		for path, req := range map[string]ResolveRequest{"resolve": {Spec: inSpec}, "resolve-beside": {Spec: beside, RequirementReasons: reasons}} {
			r, err := q.Resolve(req)
			refused(c.Name+"/"+path, err, c.Error)
			if err != nil || c.Error != "" {
				continue
			}
			var eligible []string
			for _, target := range r.Targets {
				if target.Eligible {
					eligible = append(eligible, target.Machine)
				}
			}
			if strings.Join(eligible, ",") != strings.Join(c.Eligible, ",") {
				t.Errorf("%s/%s: eligible %v, want %v", c.Name, path, eligible, c.Eligible)
			}
		}
	}
}
