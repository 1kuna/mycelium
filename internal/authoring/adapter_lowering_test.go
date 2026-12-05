package authoring

import (
	"bytes"
	"errors"
	"os"
	"os/exec"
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

func TestGoTestAdapterDeclaresLockedTools(t *testing.T) {
	root := filepath.Join("..", "..")
	entry, _, _, err := ReadAdapterEntry(filepath.Join(root, ".mycelium", "adapter.yaml"), "mycelium-go-test", nil)
	if err != nil {
		t.Fatal(err)
	}
	if want := []string{"go", "git", "python3", "uv"}; !slices.Equal(entry.Needs.Tools, want) {
		t.Errorf("needs.tools = %v, want %v", entry.Needs.Tools, want)
	}
	lock := entry.Environment.LockFile
	if entry.Environment.Backend != "pixi" || lock != "env/mycelium-gate/pixi.lock" || entry.Environment.Name != "" {
		t.Fatalf("environment = %+v, want the project Pixi lock", entry.Environment)
	}
	for _, name := range []string{lock, filepath.Join(filepath.Dir(lock), "pixi.toml")} {
		if _, err := os.Stat(filepath.Join(root, name)); err != nil {
			t.Error(err)
		}
	}
}

func TestAdapterNativeRecipeBeforeResultWrapping(t *testing.T) {
	e := Entry{Spec: myce.Spec{Run: myce.RunSpec{Command: []string{"echo", "work"}}, Needs: myce.ResourceNeeds{MemoryGB: 1, Platform: myce.Platform{Required: []string{"cuda"}}}, Targets: []myce.ExecutionTarget{{OS: "linux", Arch: "amd64", Platform: "cuda"}}}, Checks: Checks{Result: []string{"true"}, Qualification: []string{"echo", "qualification"}}, Baselines: map[string]myce.ExtensionBaseline{"extension:work": {}}}
	lower := func(entry Entry) (SelectedEntry, error) {
		p, _, err := SelectEntry(Adapter{Project: "fixture", Default: "work", Entries: map[string]Entry{"work": entry}}, "")
		return p, err
	}
	e.Needs.GPU = &myce.GPUSelection{Devices: []string{"0"}}
	p, err := lower(e)
	if err != nil {
		t.Fatal(err)
	}
	if got := p.Native.Variants[0].Needs.GPU.Devices; len(got) != 1 || got[0] != "0" {
		t.Fatal("lowering changed native device restriction", got)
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

func TestEntryRequirementReasonsResolve(t *testing.T) {
	root := t.TempDir()
	t.Chdir(root)
	if err := os.Mkdir("source", 0700); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(root, "adapter.yaml")
	for _, tc := range []struct {
		name, value string
		valid       bool
	}{
		{"valid", "{host: approved parity check}", true},
		{"sequence", "[host]", false},
		{"nested value", "{host: [invalid]}", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			adapter := strings.Replace(testCPUAdapter, "    source:", "    requirement_reasons: "+tc.value+"\n    source:", 1)
			if _, err := DecodeAdapter([]byte(adapter)); (err == nil) != tc.valid {
				t.Fatalf("adapter: %v", err)
			}
			if !tc.valid {
				return
			}
			if err := os.WriteFile(path, []byte(adapter), 0600); err != nil {
				t.Fatal(err)
			}
			request, findings, err := ResolveInput(path, "", "", true)
			if err != nil || findings.sourceBlocked || request.RequirementReasons["host"] != "approved parity check" {
				t.Fatalf("resolve lost requirement reasons: %v (%v)", request.RequirementReasons, err)
			}
		})
	}
}

func TestAdapterResolveChecksGitHeadReadiness(t *testing.T) {
	t.Chdir(t.TempDir())
	git := func(args ...string) {
		t.Helper()
		if data, err := exec.Command("git", args...).CombinedOutput(); err != nil {
			t.Fatalf("git %v: %v: %s", args, err, data)
		}
	}
	write := func(path, contents string) {
		t.Helper()
		if err := os.WriteFile(path, []byte(contents), 0600); err != nil {
			t.Fatal(err)
		}
	}
	const adapter = "adapter.yaml"
	document := strings.Replace(testCPUAdapter, `directory: "source"`, "git: HEAD", 1)
	git("init")
	write(adapter, document)
	write("source.txt", "committed source")
	git("add", ".")
	git("-c", "user.name=Fixture", "-c", "user.email=fixture@example.invalid", "commit", "-m", "fixture")
	write(adapter, document+"\n# live adapter edit")
	if _, findings, err := ResolveInput(adapter, "", "", true); err != nil || findings.sourceBlocked {
		t.Fatalf("clean source with an edited adapter: %+v, %v", findings, err)
	}
	write("untracked.txt", "untracked source")
	request, findings, err := ResolveInput(adapter, "", "", true)
	if err != nil || !findings.sourceBlocked {
		t.Fatalf("dirty source was accepted: %+v, %v", findings, err)
	}
	report, err := ResolveLive(t.Context(), myce.Client{}, request, findings)
	if err != nil || len(report.Targets) != 0 || report.Hold == nil || !slices.ContainsFunc(report.Findings, func(f myce.ResolveFinding) bool {
		return f.Field == "source.readiness" && f.Side == "submitter" && strings.Contains(f.Problem, "git HEAD source is dirty")
	}) {
		t.Fatalf("resolve did not report blocked source: %+v, %v", report, err)
	}
}
