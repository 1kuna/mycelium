package authoring

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"mycelium/internal/myce"
)

func TestAdapterPlatformNarrowing(t *testing.T) {
	a, err := DecodeAdapter([]byte(`project: platform-test
entries:
  work:
    run: {command: [true]}
    needs: {cpu_cores: 1, platform: any}
    advanced: {allow_cpu_fallback: true}
`))
	if err != nil {
		t.Fatal(err)
	}
	p, original, err := SelectEntry(a, "work")
	if err != nil {
		t.Fatal(err)
	}
	for _, platform := range []string{"metal", "cuda", "xpu", "cpu"} {
		narrowed, data, err := SelectEntry(a, "work", platform)
		if err != nil || !slices.Equal(narrowed.Needs.Platform.Required, []string{platform}) || narrowed.AllowCPUFallback || bytes.Equal(original, data) {
			t.Fatalf("%s: %+v %s %v", platform, narrowed.Needs, data, err)
		}
	}
	if !p.Needs.Platform.Any || !p.AllowCPUFallback {
		t.Fatal("narrowing changed the unrestricted entry")
	}
	e := a.Entries["work"]
	e.AllowCPUFallback = false
	a.Entries["work"] = e
	_, _, err = SelectEntry(a, "work", "cpu")
	var typed *PlatformError
	if !errors.As(err, &typed) || slices.Contains(typed.Allowed, "cpu") || !slices.Contains(typed.Allowed, "metal") {
		t.Fatalf("CPU without advanced opt-in: %v", err)
	}
	e.Needs.Platform = myce.Platform{Required: []string{"cuda"}}
	a.Entries["work"] = e
	_, _, err = SelectEntry(a, "work", "metal")
	if !errors.As(err, &typed) || !slices.Equal(typed.Allowed, []string{"cuda"}) {
		t.Fatalf("required platform widened: %v", err)
	}
	e.Needs = DefaultNeeds()
	e.Targets = []myce.ExecutionTarget{{OS: "linux", Arch: "amd64", Platform: "cpu"}}
	a.Entries["work"] = e
	cpu, _, err := SelectEntry(a, "work", "cpu")
	if err != nil || !slices.Equal(cpu.Needs.Platform.Required, []string{"cpu"}) || !slices.Equal(cpu.Targets, e.Targets) {
		t.Fatalf("explicit CPU entry: %+v %v", cpu, err)
	}
	_, _, err = SelectEntry(a, "work", "metal")
	if !errors.As(err, &typed) || !slices.Equal(typed.Allowed, []string{"cpu"}) {
		t.Fatalf("CPU entry widened to GPU: %v", err)
	}
	e.Needs.Platform = myce.Platform{Any: true}
	e.Targets[0].Platform = "cuda"
	a.Entries["work"] = e
	_, _, err = SelectEntry(a, "work", "metal")
	if !errors.As(err, &typed) || !slices.Equal(typed.Allowed, []string{"cuda"}) {
		t.Fatalf("explicit target widened: %v", err)
	}
	// Native entries are narrowed by their complete variants, retaining the
	// selected variant's exact OS/architecture and authored execution.
	e = Entry{Variants: []Variant{}}
	for _, platform := range []string{"cpu", "metal"} {
		e.Variants = append(e.Variants, Variant{Target: myce.ExecutionTarget{OS: "darwin", Arch: "arm64", Platform: platform}, Execution: myce.ExecutionSpec{Main: myce.ExecutionMember{Command: []string{"true"}}}, Baselines: map[string]myce.ExtensionBaseline{"extension:work": {}}})
	}
	a.Entries["work"] = e
	native, _, err := SelectEntry(a, "work", "metal")
	if err != nil || len(native.Native.Variants) != 1 || native.Native.Variants[0].Target.Platform != "metal" || len(native.Targets) != 1 {
		t.Fatalf("native narrowing: %+v %v", native, err)
	}
	_, _, err = SelectEntry(a, "work", "cuda")
	if !errors.As(err, &typed) || !slices.Equal(typed.Allowed, []string{"cpu", "metal"}) {
		t.Fatalf("native widened: %v", err)
	}
}

func TestAdapterNativeRecipeBeforeResultWrapping(t *testing.T) {
	e := Entry{Spec: myce.Spec{Run: myce.RunSpec{Command: []string{"echo", "work"}}, Needs: myce.ResourceNeeds{MemoryGB: 1, Platform: myce.Platform{Required: []string{"cuda"}}}, Targets: []myce.ExecutionTarget{{OS: "linux", Arch: "amd64", Platform: "cuda"}}}, Checks: Checks{Result: []string{"true"}, Qualification: []string{"echo", "qualification"}}, Baselines: map[string]myce.ExtensionBaseline{"extension:work": {}}}
	lower := func(entry Entry) (Profile, error) {
		p, _, err := SelectEntry(Adapter{Project: "fixture", Default: "work", Entries: map[string]Entry{"work": entry}}, "")
		return p, err
	}
	e.Needs.GPU = &myce.GPUSelection{Devices: []string{"0"}}
	p, err := lower(e)
	if err != nil {
		t.Fatal(err)
	}
	if advice := p.PlacementAdvisories(); len(advice) != 1 || !strings.HasPrefix(advice[0], "Device pin") {
		t.Fatal("lowered native device pin bypassed advice", advice)
	}
	if got := p.Native.Variants[0].Needs.GPU.Devices; len(got) != 1 || got[0] != "0" {
		t.Fatal("advice changed native device restriction", got)
	}
	p.RequirementReasons = map[string]string{"device": "architecture: diagnostic requires this physical device"}
	if advice := p.PlacementAdvisories(); len(advice) != 0 {
		t.Fatal("native device exception ignored", advice)
	}
	conflict := e
	conflict.Targets = append(slices.Clone(e.Targets), myce.ExecutionTarget{OS: "darwin", Arch: "arm64", Platform: "metal"})
	if _, err := lower(conflict); err == nil {
		t.Fatal("native lowering widened required platforms")
	}
	v := Entry{Variants: []Variant{{Target: e.Targets[0], Needs: myce.ResourceNeeds{MemoryGB: 1}, Checks: e.Checks, Baselines: e.Baselines}}}
	if _, err := lower(v); err == nil {
		t.Fatal("result check manufactured a missing native main command")
	}
	v.Spec.After = &myce.PieceDependency{Job: "parent", Piece: "piece"}
	v.Variants[0].Execution.Main.Command = []string{"echo", "work"}
	if err := ValidateEntry(v); err == nil {
		t.Fatal("variant result check bypassed after restriction")
	}
	v.Spec.After = nil
	v.Variants[0].Execution.Main.Command = []string{""}
	if _, err := lower(v); err == nil {
		t.Fatal("result check manufactured an empty native executable")
	}
}

func TestProfileRequirementReasonsResolveAndAdapterSchema(t *testing.T) {
	root := t.TempDir()
	dir := filepath.Join(root, ".mycelium", "profiles")
	if err := os.MkdirAll(dir, 0700); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "work.yaml")
	profile := `name: work
project: example
class: experiment
source: {directory: source}
run: {command: [echo, ok]}
needs: {cpu_cores: 1, memory_gb: 1}
targets: [{os: linux, arch: amd64, platform: cpu}]
check: [true]
`
	for _, tc := range []struct {
		name, value string
		valid       bool
	}{
		{"valid", "{host: approved parity check}", true},
		{"sequence", "[host]", false},
		{"nested value", "{host: [invalid]}", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := os.WriteFile(path, []byte(profile+"requirement_reasons: "+tc.value+"\n"), 0600); err != nil {
				t.Fatal(err)
			}
			p, _, _, err := ReadProfile(path)
			adapter := strings.Replace(testCPUAdapter, "    source:", "    requirement_reasons: "+tc.value+"\n    source:", 1)
			_, adapterErr := DecodeAdapter([]byte(adapter))
			if (err == nil) != tc.valid || (adapterErr == nil) != tc.valid {
				t.Fatalf("profile: %v; adapter: %v", err, adapterErr)
			}
			if !tc.valid {
				return
			}
			if p.RequirementReasons["host"] != "approved parity check" {
				t.Fatal(p.RequirementReasons)
			}
			request, _, err := ResolveInput(path, "", "", true)
			if err != nil || request.RequirementReasons["host"] != "approved parity check" {
				t.Fatalf("resolve lost requirement reasons: %v (%v)", request.RequirementReasons, err)
			}
		})
	}
}
