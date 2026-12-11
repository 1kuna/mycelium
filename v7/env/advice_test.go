package env

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"mycelium/v7/contract"
)

func fleet() contract.View {
	cuda := contract.MachineView{ID: "gpu-box", Fresh: true, Inventory: contract.Inventory{Kind: contract.MachineKind{OS: "linux", Arch: "amd64", Platforms: []string{"cpu", "cuda"}},
		LogicalCPUs: 32, RAMBytes: 128 << 30, Devices: []contract.Device{{ID: "cuda:0", Platform: "cuda", MemoryBytes: 24 << 30}}}}
	mac := contract.MachineView{ID: "owner-laptop-7", Fresh: true, Inventory: contract.Inventory{Kind: contract.MachineKind{OS: "darwin", Arch: "arm64", Platforms: []string{"cpu", "metal"}},
		LogicalCPUs: 12, RAMBytes: 64 << 30, Devices: []contract.Device{{ID: "metal:0", Platform: "metal", MemoryBytes: 64 << 30, Unified: true}}}}
	return contract.View{At: time.Unix(100, 0), Machines: []contract.MachineView{cuda, mac}}
}

func TestResolveNamesWhyEachMachineCan(t *testing.T) {
	body, _ := json.Marshal(map[string]any{"spec": contract.Spec{Needs: contract.ResourceNeeds{Platform: contract.Platform{Any: true}, MinDeviceMemoryGB: 32}}})
	out, err := Resolve(t.Context(), body, fleet())
	if err != nil {
		t.Fatal(err)
	}
	r := out.(ResolveReport)
	if len(r.Resolved) != 1 || !strings.HasPrefix(r.Resolved[0], "owner-laptop-7 darwin/arm64/metal") || r.Hold != nil {
		t.Fatalf("resolved %v", r.Resolved)
	}
	for _, target := range r.Targets {
		if target.Machine == "gpu-box" && (target.Eligible || !strings.Contains(target.Reason, "device memory")) {
			t.Fatalf("gpu-box: %+v", target)
		}
	}
	// A pin folds as at submission; nothing fits a missing host.
	body, _ = json.Marshal(map[string]any{"spec": map[string]any{"needs": map[string]any{"platform": map[string]any{"required": []string{"cpu"}}},
		"advanced": map[string]any{"pin": map[string]any{"host": "elsewhere", "reason": "data_residency: stays"}}}})
	out, err = Resolve(t.Context(), body, fleet())
	if r := out.(ResolveReport); err != nil || len(r.Resolved) != 0 || r.Hold == nil || r.Hold.Kind != contract.ReasonCantRunAnywhere {
		t.Fatalf("pinned: %+v %v", r, err)
	}
	b, _ := json.Marshal(out)
	for _, field := range []string{`"observed_at"`, `"resolved"`, `"targets"`, `"findings"`, `"notes"`, `"hold"`} {
		if !strings.Contains(string(b), field) {
			t.Errorf("resolve reply lacks %s", field)
		}
	}
}

func TestResolveDistinguishesUncheckedToolsFromMissingTools(t *testing.T) {
	v := fleet()
	v.Machines = v.Machines[1:]
	inv := &v.Machines[0].Inventory
	body, err := json.Marshal(resolveRequest{Spec: contract.Spec{Needs: contract.ResourceNeeds{Tools: []string{"tar", "zip"}}}})
	if err != nil {
		t.Fatal(err)
	}
	check := func(eligible bool, reason string) {
		t.Helper()
		out, err := Resolve(t.Context(), body, v)
		if err != nil {
			t.Fatal(err)
		}
		r := out.(ResolveReport)
		if len(r.Targets) != 1 || r.Targets[0].Eligible != eligible || !strings.Contains(r.Targets[0].Reason, reason) ||
			(r.Hold == nil) != eligible || (len(r.Resolved) == 1) != eligible {
			t.Fatalf("want eligible=%v and reason containing %q, got %+v", eligible, reason, r)
		}
	}
	check(true, "tools verified after submission: tar, zip")
	inv.ToolsAsked = []string{"zip"}
	check(false, "zip missing from")
	inv.Tools = []string{"zip"}
	check(true, "tools verified after submission: tar")
	inv.Lanes = []contract.ExecutionLane{{Kind: inv.Kind, ToolsAsked: []string{"tar"}, Tools: []string{"zip"}}}
	check(false, "tar missing from")
	inv.Lanes[0].Tools = []string{"tar", "zip"}
	check(true, "eligible")
}

func TestPortabilityByMachineKind(t *testing.T) {
	x := fixtureExtension(t, "true")
	v := fleet()
	v.Machines[1].Inventory.Kind = contract.MachineKind{OS: x.Variants[0].Target.OS, Arch: x.Variants[0].Target.Arch, Platforms: []string{"cpu", "fake"}}
	v.Machines[1].Inventory.Devices = []contract.Device{{ID: "fake:0", Platform: "fake", MemoryBytes: 8 << 30}}
	v.Machines[1].Inventory.Sandbox = []string{"seatbelt"}
	v.Extensions = []contract.Extension{*x}
	body, _ := json.Marshal(map[string]any{"extension": "fixture@1"})
	out, err := Portability(t.Context(), body, v)
	if err != nil {
		t.Fatal(err)
	}
	r := out.(PortabilityReport)
	if len(r.Targets) != 1 || !r.Targets[0].Observed || len(r.Targets[0].Hosts) != 1 {
		t.Fatalf("%+v", r)
	}
	h := r.Targets[0].Hosts[0]
	if h.Host != "host-2" || h.Admission != "eligible" || h.Prepared != "builds on first use" || h.Qualification != "checks on first use" {
		t.Fatalf("host %+v", h)
	}
	b, _ := json.Marshal(out)
	if strings.Contains(string(b), v.Machines[1].ID) {
		t.Fatal("portability names a host")
	}
}

func TestResolveRespectsNPMNodeLayerPlatforms(t *testing.T) {
	v := fleet()
	v.Machines[0].Inventory.Sandbox, v.Machines[0].Inventory.ProjectNPM = []string{"bwrap"}, true
	v.Machines[1].Inventory.Sandbox, v.Machines[1].Inventory.ProjectNPM = []string{"seatbelt"}, true
	body, _ := json.Marshal(resolveRequest{Spec: contract.Spec{Environment: contract.Environment{
		Backend: "npm", LockFile: "package-lock.json",
		Files: map[string][]byte{
			"package.json":      []byte(`{}`),
			"package-lock.json": []byte(`{"lockfileVersion":3,"packages":{}}`),
			"pixi.toml":         []byte("[workspace]"),
			"pixi.lock":         []byte("version: 6\nenvironments: {default: {packages: {linux-64: []}}}\npackages: []"),
		},
	}}})
	out, err := Resolve(t.Context(), body, v)
	if err != nil {
		t.Fatal(err)
	}
	r := out.(ResolveReport)
	if len(r.Resolved) != 1 || !strings.HasPrefix(r.Resolved[0], v.Machines[0].ID+" ") ||
		len(r.Targets) != 2 || r.Targets[1].Eligible || !strings.Contains(r.Targets[1].Reason, "locked Pixi Node layer") {
		t.Fatalf("resolve disagreed with the lock platform: %+v", r)
	}
}
