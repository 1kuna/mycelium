package authoring

import (
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"gopkg.in/yaml.v3"
)

func TestConvertProfilePreservesEntry(t *testing.T) {
	// Reduced consumer shapes with synthetic commands, paths and data.
	for _, tc := range []struct {
		name, path, key, profile string
	}{
		{
			"mixed-case catalog job", ".mycelium/profiles/bootstrap.yaml", "catalog-bootstrap-v2",
			`name: catalog-bootstrap-V2
project: fixture
class: experiment
source: {git: HEAD, paths: [tools/]}
run: {command: [python3, -m, tools.bootstrap]}
needs: {platform: cpu, cpu_cores: 1, memory: auto}
advanced: {wall_time: 15m}
targets: [{os: linux, arch: amd64, platform: cpu}]
environment: cpu-tools
outputs: {result.json: results}
check: [test, -s, result.json]
`,
		},
		{
			"Darwin-only CI with a project lock", ".mycelium/profiles/native-darwin.yaml", "native-darwin",
			`name: native-darwin
project: fixture
class: test
source: {git: HEAD}
targets: [{os: darwin, arch: arm64}]
needs: {cpu_cores: 2, memory: auto, platform: cpu}
environment: {backend: pixi, lock_file: env/pixi.lock}
inputs: {checkout.bundle: .mycelium/receipts/checkout.bundle}
run: {command: [sh, scripts/verify.sh], env: {CI: "1", PYTHONUNBUFFERED: "1"}}
advanced: {isolation: ci, portable: true, disk: {scratch_bytes: 1073741824}}
outputs: {run.log: results}
`,
		},
		{
			"multi-arch build with a queue-side lock", ".mycelium/profiles/frontend.yaml", "frontend-build",
			`name: frontend-build
project: fixture
class: test
source: {git: HEAD}
run: {command: [sh, scripts/build.sh]}
needs: {cpu_cores: 1, memory: auto, platform: cpu}
targets:
  - {os: linux, arch: amd64, platform: cpu}
  - {os: linux, arch: arm64, platform: cpu}
  - {os: darwin, arch: arm64, platform: cpu}
environment: {lock_file: /queue/env/requirements.txt, python: "3.13", platforms: [cpu]}
outputs: {frontend.tar.gz: results, logs/: results}
check: [test, -s, frontend.tar.gz]
`,
		},
		{
			"per-run JSON with frozen Git and overlays", "scratch/generated profile.json", "per-run-cpu",
			`{
  "name":"per-run-cpu","project":"fixture","class":"experiment",
  "source":{"git":"frozen-ref","paths":["scripts/run.py"]},
  "needs":{"platform":"cpu","cpu_cores":2},
  "targets":[{"os":"linux","arch":"amd64","platform":"cpu"},{"os":"darwin","arch":"arm64","platform":"cpu"}],
  "environment":{"lock_file":"env/requirements.txt","python":"3.12","platforms":["cpu"]},
  "run":{"command":["python","scripts/run.py","--plan","plan.json"],"env":{"OMP_NUM_THREADS":"2"}},
  "inputs":{"plan.json":"scratch/plan.json"},
  "outputs":{"result.tar":"results","report.json":"results"},
  "check":["test","-s","report.json"],
  "advanced":{"resumable":true},"memory_class":"per_item"
}
`,
		},
		{
			"GPU experiment with scoped source and shared data", ".mycelium/profiles/gpu.yaml", "gpu-experiment",
			`name: gpu-experiment
project: fixture
class: experiment
source: {git: HEAD, paths: [src, scripts/run.py]}
targets: [{os: linux, arch: arm64, platform: cuda}]
needs: {platform: cuda, cpu_cores: 2, memory: auto}
resumable: false
isolation: sandboxed
environment: {lock_file: /queue/env/requirements.txt, python: "3.12", platforms: [cuda]}
shared_inputs:
  cache: {nas: data/cache, manifest_file: data/manifest.json, size_bytes: 17}
run: {command: [python, scripts/run.py], env: {RUN_MODE: gpu}}
outputs: {result.json: results}
`,
		},
		{
			// A zero top-level value yields to advanced, as in FoldAdvanced.
			"zero top-level isolation under an advanced sandbox", ".mycelium/profiles/sandboxed.yaml", "sandboxed",
			`name: sandboxed
project: fixture
class: experiment
source: {git: HEAD}
run: {command: [sh, run.sh]}
needs: {cpu_cores: 1, platform: cpu}
isolation: ""
resumable: false
advanced: {isolation: sandboxed, wall_time: 10m}
outputs: {result.txt: results}
`,
		},
		{
			// Production without targets depends on the folded portable flag.
			"production portable discovery set under advanced", ".mycelium/profiles/discovered.yaml", "discovered",
			`name: discovered
project: fixture
class: production
source: {git: HEAD}
run: {command: [sh, run.sh]}
needs: {cpu_cores: 1, platform: cpu}
environment: cpu-tools
advanced: {portable: true}
outputs: {result.txt: results}
`,
		},
		{
			// The queue reads device memory without a platform as any accelerator.
			"device memory without a platform", ".mycelium/profiles/device.yaml", "device",
			`name: device
project: fixture
class: experiment
source: {git: HEAD}
run: {command: [python, run.py]}
needs: {min_device_memory_gb: 24}
targets: [{os: linux, arch: amd64, platform: cuda}]
outputs: {result.txt: results}
`,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := t.TempDir()
			path := filepath.Join(root, tc.path)
			if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(path, []byte(tc.profile), 0600); err != nil {
				t.Fatal(err)
			}
			plan, err := ConvertAdapter(t.Context(), ConversionOptions{
				Root: root, Sources: []ConversionSource{{Kind: "profile", Path: path}},
			})
			if refused, ok := err.(*ConversionRefused); ok {
				t.Fatal(refused.Problems)
			}
			if err != nil {
				t.Fatal(err)
			}
			if plan.Default != tc.key {
				t.Fatalf("entry key = %q, want %q", plan.Default, tc.key)
			}
			adapter, err := DecodeAdapter(plan.YAML)
			if err != nil {
				t.Fatal(err)
			}
			selected, _, err := SelectEntry(adapter, tc.key)
			if err != nil {
				t.Fatal(err)
			}

			// Compare the whole lowered spec with the authored profile after
			// its old advanced-field normalization.
			var original legacyProfile
			if err := yaml.Unmarshal([]byte(tc.profile), &original); err != nil {
				t.Fatal(err)
			}
			if _, err := original.Spec.FoldAdvanced(); err != nil {
				t.Fatal(err)
			}
			want := SelectedEntry{
				Spec: original.Spec, Source: original.Source, Check: original.Check,
				MemoryClass: original.MemoryClass,
			}
			gotSpec, err := json.Marshal(selected.Spec)
			if err != nil {
				t.Fatal(err)
			}
			wantSpec, err := json.Marshal(want.Spec)
			if err != nil {
				t.Fatal(err)
			}
			if string(gotSpec) != string(wantSpec) {
				t.Fatalf("lowered spec changed:\n got %s\nwant %s", gotSpec, wantSpec)
			}
			if !reflect.DeepEqual(selected.Source, want.Source) || !reflect.DeepEqual(selected.Check, want.Check) ||
				selected.MemoryClass != want.MemoryClass || selected.Native != nil {
				t.Fatalf("lowered recipe changed: source=%+v check=%v memory_class=%q native=%v",
					selected.Source, selected.Check, selected.MemoryClass, selected.Native != nil)
			}

			if selected.Environment.LockFile != "env/requirements.txt" {
				return
			}
			lock := []byte("fixture==1.2.3\n")
			if err := os.Mkdir(filepath.Join(root, "env"), 0700); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(root, selected.Environment.LockFile), lock, 0600); err != nil {
				t.Fatal(err)
			}
			if err := AttachEnvironmentLock(&selected.Spec, root); err != nil {
				t.Fatal(err)
			}
			if got := selected.Environment.Files["requirements.txt"]; string(got) != string(lock) {
				t.Fatalf("frozen lock = %q, want %q", got, lock)
			}
		})
	}
}

func TestExistingEntryDefaultSubmissionKey(t *testing.T) {
	root := t.TempDir()
	t.Chdir(root)
	if err := os.MkdirAll(".mycelium/receipts", 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir("payload", 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile("payload/input.txt", []byte("fixture\n"), 0644); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod("payload/input.txt", 0644); err != nil {
		t.Fatal(err)
	}
	const file = ".mycelium/receipts/temporary adapter.yaml"
	if err := os.WriteFile(file, []byte(`project: conversion-review
entries:
  render-cpu:
    name: Render-CPU
    source: {directory: payload}
    run: {command: [sh, -c, "cat input.txt > result.txt"]}
    outputs: {result.txt: results}
`), 0600); err != nil {
		t.Fatal(err)
	}
	selected, projectRoot, recipe, err := ReadAdapterEntry(file, "render-cpu", nil)
	if err != nil {
		t.Fatal(err)
	}
	plan, err := PlanSubmission(t.Context(), projectRoot, selected, recipe, []string{}, nil, SubmissionOverrides{}, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	key, err := plan.Identify(t.Context(), "")
	if err != nil {
		t.Fatal(err)
	}
	// The same entry submitted by the pre-cutover CLI returns this key.
	const beforeCutover = "profile-ed98a8c14e75566b6da1eb7866a23d286bf6379af8ac966a6b178906c40ca9ce"
	if key != beforeCutover {
		t.Fatalf("existing entry key = %q, want %q", key, beforeCutover)
	}
}

func TestConvertProfileRelocatesRootPaths(t *testing.T) {
	// A profile under another project's .mycelium/profiles read its paths from
	// that project; the entry reads them from the conversion root.
	root := t.TempDir()
	path := filepath.Join(root, "other", ".mycelium", "profiles", "work.yaml")
	if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		t.Fatal(err)
	}
	profile := `name: work
project: fixture
class: experiment
source: {directory: payload}
run: {command: [sh, run.sh]}
needs: {cpu_cores: 1, platform: cpu}
inputs: {plan.json: plans/plan.json}
shared_inputs:
  data: {local: data/blob.bin}
environment: {lock_file: env/requirements.txt}
outputs: {result.txt: results}
`
	if err := os.WriteFile(path, []byte(profile), 0600); err != nil {
		t.Fatal(err)
	}
	plan, err := ConvertAdapter(t.Context(), ConversionOptions{Root: root, Sources: []ConversionSource{{Kind: "profile", Path: path}}})
	if err != nil {
		t.Fatal(err)
	}
	adapter, err := DecodeAdapter(plan.YAML)
	if err != nil {
		t.Fatal(err)
	}
	e := adapter.Entries["work"]
	if e.Source.Directory != "other/payload" || e.Inputs["plan.json"] != "other/plans/plan.json" ||
		e.SharedInputs["data"].Local != "other/data/blob.bin" || e.Environment.LockFile != "other/env/requirements.txt" {
		t.Fatalf("paths not relocated: source=%q inputs=%v shared=%q lock=%q", e.Source.Directory, e.Inputs, e.SharedInputs["data"].Local, e.Environment.LockFile)
	}
}
