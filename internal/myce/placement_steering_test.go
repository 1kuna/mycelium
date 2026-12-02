package myce

import (
	"fmt"
	"os"
	"reflect"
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
	j, err := q.Submit(s)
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

// main 81f871725 gave these offers for the same jobs and fleet; the branch
// must give the same ones, and each case's advanced.pin form must too.
var mainSteeringOffers = map[string]string{
	"free/abc":                            "a",
	"free/cba":                            "a",
	"prefer-host-b/abc":                   "b",
	"prefer-host-b/cba":                   "b",
	"pin-host-b/abc":                      "b",
	"pin-host-b/cba":                      "b",
	"pin-host-b-c/abc":                    "b",
	"pin-host-b-c/cba":                    "b",
	"prefer-host-z/abc":                   "a",
	"prefer-host-z/cba":                   "a",
	"pin-host-z/abc":                      "-,-",
	"pin-host-z/cba":                      "-,-",
	"prefer-not-a/abc":                    "b",
	"prefer-not-a/cba":                    "b",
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

func TestPlacementSteeringOffersMatchMain(t *testing.T) {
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
			if want := mainSteeringOffers[key]; got != want {
				t.Errorf("%s: offers %q, main gave %q", key, got, want)
			}
			if c.pin != nil {
				if got := steeringOffers(t, c.pin, order); got != mainSteeringOffers[key] {
					t.Errorf("%s with advanced.pin: offers %q, main gave %q for the legacy form", key, got, mainSteeringOffers[key])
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
	for _, bad := range []Pin{
		{Reason: steeringReason},
		{Host: "b", Device: "0", Reason: steeringReason},
		{Host: "b"},
		{Host: "b", Reason: "waiting: it was free last time"},
		{Target: "linux/amd64/cuda/extra", Reason: steeringReason},
	} {
		s := spec("experiment")
		pinOf(bad)(&s)
		s.Advanced.Pin.Reason = bad.Reason
		if _, err := s.FoldAdvanced(); err == nil {
			t.Errorf("accepted pin %+v", bad)
		}
	}
	s := spec("experiment")
	s.AllowedMachines = []string{"a"}
	pinOf(Pin{Host: "b"})(&s)
	if _, err := s.FoldAdvanced(); err == nil {
		t.Error("accepted a pin beside a host list")
	}
}

// The submitter drops host lists that only steer, and keeps every list that
// binds on main, so a hard requirement is never lost.
func TestSubmitterDropsOnlyHostPreferences(t *testing.T) {
	for _, c := range []struct {
		name  string
		shape func(*Spec)
		kept  bool
		note  string
	}{
		{"preference", func(s *Spec) { s.AllowedMachines, s.ExcludedMachines = []string{"b"}, []string{"a"} }, false, "dropped allowed_machines"},
		{"reasoned", func(s *Spec) {
			s.AllowedMachines = []string{"b", "c"}
			s.RequirementReasons = map[string]string{"host": steeringReason}
		}, true, "accepted for one release"},
		{"worker-local", func(s *Spec) { s.AllowedMachines, s.Run.Workdir = []string{"b"}, "/srv/data" }, true, "worker-local path"},
		{"pin", pinOf(Pin{Host: "b"}), true, ""},
	} {
		s := spec("experiment")
		c.shape(&s)
		var pin *Pin
		if s.Advanced != nil {
			pin = s.Advanced.Pin
		}
		if _, err := s.FoldAdvanced(); err != nil {
			t.Fatal(c.name, err)
		}
		notes := s.DropPlacementPreferences(pin)
		if kept := len(s.AllowedMachines) > 0; kept != c.kept {
			t.Errorf("%s: kept host list = %v", c.name, kept)
		}
		if c.note == "" && len(notes) > 0 || c.note != "" && (len(notes) != 1 || !strings.Contains(notes[0], c.note)) {
			t.Errorf("%s: notes %q", c.name, notes)
		}
	}
}
