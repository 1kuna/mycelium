package author

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"mycelium/v7/contract"
	"mycelium/v7/env"
	"mycelium/v7/internal/smoketest"
)

// myce init writes byte-for-byte the adapter r6.77 wrote.
func TestInitMatchesR677(t *testing.T) {
	var golden map[string]struct {
		YAML string `json:"yaml"`
	}
	b, err := os.ReadFile("testdata/golden/r677.json")
	if err == nil {
		err = json.Unmarshal(b, &golden)
	}
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		name  string
		opts  InitOptions
		files map[string]string
	}{
		{"init/uv", InitOptions{}, map[string]string{"uv.lock": "", "pyproject.toml": "requires-python = \">=3.12\"\n"}},
		{"init/pixi-resumable", InitOptions{Entry: "train", Resumable: true, Command: []string{"python", "train.py"}, Outputs: []string{"model.pt", "logs/"}}, map[string]string{"pixi.lock": "", "pixi.toml": ""}},
		{"init/plain", InitOptions{Entry: "build", Command: []string{"make", "all"}}, nil},
	} {
		dir := filepath.Join(t.TempDir(), "My Project")
		os.MkdirAll(dir, 0755)
		for n, body := range c.files {
			os.WriteFile(filepath.Join(dir, n), []byte(body), 0644)
		}
		if err := Init(dir, c.opts); err != nil {
			t.Fatal(c.name, err)
		}
		got, _ := os.ReadFile(filepath.Join(dir, ".mycelium", "adapter.yaml"))
		if want := golden[c.name].YAML; string(got) != want || want == "" {
			t.Errorf("%s:\n%s\nr6.77:\n%s", c.name, got, want)
		}
		if err := Init(dir, c.opts); err == nil {
			t.Errorf("%s: overwrote an existing adapter", c.name)
		}
	}
	both := t.TempDir()
	for _, n := range []string{"uv.lock", "pixi.lock"} {
		os.WriteFile(filepath.Join(both, n), nil, 0644)
	}
	if err := Init(both, InitOptions{}); err == nil || !strings.Contains(err.Error(), "--lock") {
		t.Fatalf("two locks: %v", err)
	}
	if err := Init(t.TempDir(), InitOptions{Resumable: true}); err == nil {
		t.Fatal("resumable template without a command")
	}
}

func TestCommand(t *testing.T) {
	deadline, class := "2026-12-24T09:00:00Z", "deadline"
	s, err := Command(contract.Overrides{Deadline: &deadline}, []string{"/usr/bin/python3", "x.py"}, "cuda", 4, "", "", "")
	if err != nil {
		t.Fatal(err)
	}
	if s.Project != "default" || s.Name != "python3" || s.AuthoringOrigin != "command" || s.Needs.CPUCores != 4 ||
		strings.Join(s.Needs.Platform.Required, ",") != "cuda" || !strings.HasPrefix(s.SubmissionKey, "run-") || s.Deadline == nil {
		t.Fatalf("%+v", s)
	}
	if s2, _ := Command(contract.Overrides{}, []string{"true"}, "", 0, "p", "", ""); s2.SubmissionKey == s.SubmissionKey || s2.Needs.Platform.Required[0] != "cpu" {
		t.Fatal("random keys repeat or default is not CPU")
	}
	if s3, _ := Command(contract.Overrides{Key: "k", Class: &class}, []string{"true"}, "", 0, "p", "", "n"); s3.SubmissionKey != "k" || s3.Class != class || s3.Name != "n" {
		t.Fatalf("%+v", s3)
	}
	for _, gpu := range []string{"fake", "tpu"} {
		if _, err := Command(contract.Overrides{}, []string{"true"}, gpu, 0, "", "", ""); err == nil {
			t.Fatalf("gpu %s accepted", gpu)
		}
	}
}

func TestCheck(t *testing.T) {
	if err := Check("testdata/golden/projects/quickstart/examples/quickstart.yaml", "quickstart"); err != nil {
		t.Fatal(err)
	}
	if err := Check("testdata/golden/batch/basic.yaml", ""); err != nil {
		t.Fatal(err)
	}
	if err := Check("testdata/golden/refuse/unknown-field.yaml", ""); err == nil {
		t.Fatal("unknown field passed")
	}
	if err := Check("testdata/golden/projects/quickstart/examples/quickstart.yaml", "missing"); err == nil {
		t.Fatal("missing entry passed")
	}
}

func TestCheckRejectsInvalidBatchWallTime(t *testing.T) {
	path := filepath.Join(t.TempDir(), "job.yaml")
	const job = "project: report\nname: sample\nrun: {command: ['true']}\nneeds: {platform: cpu, memory_gb: 1}\nwall_time: invalid\n"
	if err := os.WriteFile(path, []byte(job), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := Check(path, ""); err == nil || !strings.Contains(err.Error(), "wall_time") {
		t.Fatalf("Check returned %v, want an invalid wall_time error", err)
	}
}

func TestAdviceKeepsLockAndIdentityWithoutBuildSources(t *testing.T) {
	t.Chdir(project(t, "http-stage", false))
	const path = "examples/adapters/http-stage.yaml"
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	// A build command bundles the full source a second time in recipe.Files.
	adapter := strings.Replace(string(data), "backend: uv", "build: [sh, build.sh]", 1)
	if err := os.WriteFile(path, []byte(adapter), 0o600); err != nil {
		t.Fatal(err)
	}
	sub, err := Advice(t.Context(), path, "", nil)
	if err != nil {
		t.Fatal(err)
	}
	x := sub.Extension
	if x == nil || x.Digest == "" || x.Digest != sub.Spec.ExtensionDigest || len(x.Files) != 0 {
		t.Fatal("advice must retain the exact extension identity and omit its source")
	}
	r := x.Variants[0].Environments["app"]
	if _, ok := r.Files["requirements.txt"]; !ok || len(r.Files) != 1 || r.Key == "" || len(r.Build) == 0 {
		t.Fatal("advice must carry only the environment key and lock")
	}
}

func TestAdviceRecognizesPreparedNPMBuild(t *testing.T) {
	t.Chdir(t.TempDir())
	const adapter = `project: p
entries:
  demo:
    source: {directory: src}
    variants:
      - target: {os: linux, arch: amd64, platform: cpu}
        environments: {app: {backend: npm, lock_file: package-lock.json, build: [sh, build.sh]}}
        execution: {main: {command: [node, app.js], environment: app}}
        checks: {qualification: [sh, check.sh]}
        baselines: {'extension:demo': {input: in.txt, output: out.txt, measure: exact, native: n, variation: v}}
`
	if err := os.Mkdir("src", 0o700); err != nil {
		t.Fatal(err)
	}
	for name, body := range map[string]string{
		"adapter.yaml": adapter, "src/package.json": "{}", "src/package-lock.json": `{"lockfileVersion":3,"packages":{}}`,
		"src/build.sh": "echo build", "src/app.js": "console.log(1)", "src/check.sh": "true",
		"src/in.txt": "1", "src/out.txt": "1",
	} {
		if err := os.WriteFile(name, []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	sub, _ := freezeEntry(t, "adapter.yaml", "demo", contract.Overrides{})
	x, err := env.Register(*sub.Extension)
	if err != nil {
		t.Fatal(err)
	}
	key := env.RecipeKey(x.Variants[0].Environments["app"])
	advice, err := Advice(t.Context(), "adapter.yaml", "demo", nil)
	if err != nil {
		t.Fatal(err)
	}
	body, err := json.Marshal(map[string]any{"spec": advice.Spec, "recipe": advice.Extension})
	if err != nil {
		t.Fatal(err)
	}
	view := contract.View{Machines: []contract.MachineView{{Ready: []string{key}, Fresh: true,
		Inventory: contract.Inventory{Kind: contract.MachineKind{OS: "linux", Arch: "amd64", Platforms: []string{"cpu"}},
			LogicalCPUs: 4, Tools: []string{"node", "npm"}, Sandbox: []string{"bwrap"}}}}}
	out, err := env.Portability(t.Context(), body, view)
	if err != nil {
		t.Fatal(err)
	}
	targets := out.(env.PortabilityReport).Targets
	if len(targets) != 1 || len(targets[0].Hosts) != 1 || targets[0].Hosts[0].Prepared != "ready" ||
		targets[0].Hosts[0].Builds[key] != "ready" {
		t.Fatalf("prepared npm key %q not recognized: %+v", key, targets)
	}
}

func TestNarrowEntryToDeclaredCPU(t *testing.T) {
	for _, platforms := range []string{"[cuda, cpu]", "{preferred: [metal, cpu]}"} {
		a, err := decodeAdapter([]byte("project: p\nentries:\n  demo:\n    run: {command: [demo]}\n    needs: {platform: " + platforms + "}\n"))
		if err != nil {
			t.Fatal(err)
		}
		p, err := a.selectEntry("demo", "cpu")
		if err != nil || !reflect.DeepEqual(p.Needs.Platform, contract.Platform{Required: []string{"cpu"}}) {
			t.Fatalf("narrow %s to CPU: %+v, %v", platforms, p.Needs.Platform, err)
		}
		e := a.Entries["demo"]
		e.Needs.GPU = &contract.GPUSelection{Shardable: true}
		a.Entries["demo"] = e
		// A retry from another checkout must send the same authored list
		// as the pre-upgrade client, even if one route cannot be placed.
		if full, err := a.selectEntry("demo", ""); err != nil || !reflect.DeepEqual(full.Needs, e.Needs) {
			t.Fatalf("changed submitted requirements for %s: %+v, %v", platforms, full.Needs, err)
		}
		if _, err := a.selectEntry("demo", "cpu"); !errors.As(err, new(*PlatformError)) {
			t.Fatalf("narrow %s with a GPU selector to CPU: %v", platforms, err)
		}
		e.AllowCPUFallback = true
		a.Entries["demo"] = e
		p, err = a.selectEntry("demo", "cpu")
		if err != nil || p.Needs.GPU != nil {
			t.Fatalf("explicit CPU fallback was lost: %v", err)
		}
	}
}

func TestEntryCollectsNPMRecipeFindings(t *testing.T) {
	dir := t.TempDir()
	t.Chdir(dir)
	adapter := filepath.Join(dir, "mycelium.yaml")
	for name, contents := range map[string]string{
		"mycelium.yaml":     "project: fixture\nentries:\n  test:\n    run: {command: [node]}\n    targets: [{os: darwin}]\n    environment: {backend: npm, lock_file: ./package-lock.json}\n",
		"package.json":      `{"bad": }`,
		"package-lock.json": `{"lockfileVersion": 3, "packages": {}}`,
		"pixi.lock":         "version: 7\nenvironments: {default: {packages: {linux-64: []}}}\npackages: []",
	} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(contents), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	_, _, err := LockEntry(t.Context(), adapter, "test", contract.Overrides{})
	if err == nil || !strings.Contains(err.Error(), "pixi.toml") || !strings.Contains(err.Error(), "package.json must be a valid JSON object") ||
		!strings.Contains(err.Error(), "job_platform_invalid") || strings.Contains(err.Error(), "work-tree-relative path") {
		t.Fatalf("entry did not surface all frozen recipe findings: %v", err)
	}
}

func freezeEntry(t *testing.T, adapter, entry string, overrides contract.Overrides) (contract.Submission, func()) {
	t.Helper()
	sub, release, err := LockEntry(t.Context(), adapter, entry, overrides)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(release)
	return sub, release
}

// Simulate a stalled sender by retaining its pin across a second key
// and a retry that finishes first.
func TestStalledUpload(t *testing.T) {
	t.Chdir(project(t, "synth", true))
	first, finish := freezeEntry(t, "", "", contract.Overrides{Key: "one"})
	other, release := freezeEntry(t, "", "", contract.Overrides{Key: "two"})
	retry, done := freezeEntry(t, "", "", contract.Overrides{Key: "one"})
	if retry.Source != first.Source || other.Source == first.Source {
		t.Fatal("wrong frozen inputs")
	}
	record := func(sub contract.Submission, id string) {
		if err := RecordJob(sub.Receipt, contract.Job{ID: id, State: contract.StateQueued}); err != nil {
			t.Fatal(err)
		}
	}
	record(other, "second")
	release()
	record(retry, "first")
	done()
	if err := CleanupReceipts(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(first.Source); err != nil {
		t.Fatal(err)
	}
	if err := RecordJob(first.Receipt, contract.Job{ID: "different"}); err == nil {
		t.Fatal("replaced accepted job")
	}
	record(first, "first")
	finish()
	if _, err := os.Stat(first.Source); !os.IsNotExist(err) {
		t.Fatal("last uploader left staged bytes")
	}
}

// An explicit key reused with different intent is refused locally (65);
// RecordJob keeps the job and drops the staged uploads; a repeat stages them again.
func TestReceipts(t *testing.T) {
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git is not installed")
	}
	t.Chdir(project(t, "synth", true))
	fixed := contract.Overrides{Key: "fixed"}
	sub, release := freezeEntry(t, "", "", fixed)
	if sub.Source == "" || len(sub.LocalInputs) != 1 {
		t.Fatalf("submission %+v", sub)
	}
	_, _, err := LockEntry(t.Context(), "", "", contract.Overrides{Key: "fixed", Args: []string{"changed"}})
	var r *Refusal
	if !errors.As(err, &r) || r.ExitCode() != 65 || !strings.Contains(err.Error(), "submission_key_conflict") {
		t.Fatalf("changed intent under a used key: %v", err)
	}
	// A late acknowledgement can arrive after the uploader has exited.
	const job = "abcdef0123456789"
	release()
	if err := RecordJob(sub.Receipt, contract.Job{ID: job, State: contract.StateQueued}); err != nil {
		t.Fatal(err)
	}
	_, _, err = LockEntry(t.Context(), "", "", contract.Overrides{Key: "fixed", Args: []string{"changed"}})
	var conflict *ReceiptKeyConflict
	if !errors.As(err, &conflict) || conflict.ExitCode() != 65 || conflict.JobID != job {
		t.Fatalf("changed intent under an acknowledged key: %v", err)
	}
	if _, err := os.Stat(sub.Source); !os.IsNotExist(err) {
		t.Fatal("staged source kept after acceptance")
	}
	// A repeat after acceptance freezes the same spec and bytes again, so a
	// queue that no longer knows the key can take the submission.
	again, finish := freezeEntry(t, "", "", fixed)
	if len(again.LocalInputs) != 1 || !reflect.DeepEqual(again.Spec, sub.Spec) {
		t.Fatalf("replay after acceptance: %+v", again)
	}
	staged, err := os.Stat(again.Source)
	if err != nil {
		t.Fatalf("replay after acceptance: source not staged: %v", err)
	}
	// An interrupted replay must retain its bytes until acknowledged.
	finish()
	if err := CleanupReceipts(); err != nil {
		t.Fatal(err)
	}
	retry, done := freezeEntry(t, "", "", fixed)
	if frozen, err := os.Stat(retry.Source); err != nil || !os.SameFile(staged, frozen) {
		t.Fatalf("interrupted replay lost its staged source: %s %v", retry.Source, err)
	}
	if err := RecordJob(retry.Receipt, contract.Job{ID: job, State: contract.StateQueued}); err != nil {
		t.Fatal(err)
	}
	done()
	if _, err := os.Stat(retry.Source); !os.IsNotExist(err) {
		t.Fatal("acknowledged replay left staged source after release")
	}
	// A saved entry runs the files on disk too. Its frozen copy doesn't
	// follow later edits, and only different content makes a different job.
	args := contract.Overrides{Args: []string{"new"}}
	clean, finishClean := freezeEntry(t, "", "", args)
	finishClean()
	os.WriteFile("untracked.txt", []byte("x"), 0644)
	edited, finishEdited := freezeEntry(t, "", "", args)
	defer finishEdited()
	before, err := os.ReadFile(edited.Source)
	if err != nil || edited.Spec.SubmissionKey == clean.Spec.SubmissionKey || !bytes.Contains(before, []byte("untracked.txt")) {
		t.Fatalf("uncommitted file not sent: %v", err)
	}
	if err := RecordJob(edited.Receipt, contract.Job{ID: "j-2", State: contract.StateQueued}); err != nil {
		t.Fatal(err)
	}
	if sent := JobSource("j-2"); !sent.Uncommitted() || len(sent.Base) != 40 || JobSource("j-1").Uncommitted() {
		t.Fatalf("recorded source: %+v", sent)
	}
	os.WriteFile("untracked.txt", []byte("y"), 0644)
	other, finishOther := freezeEntry(t, "", "", args)
	finishOther()
	os.WriteFile("untracked.txt", []byte("x"), 0644)
	same, finishSame := freezeEntry(t, "", "", args)
	finishSame()
	after, err := os.ReadFile(edited.Source)
	if err != nil || !bytes.Equal(before, after) || other.Spec.SubmissionKey == edited.Spec.SubmissionKey || same.Spec.SubmissionKey != edited.Spec.SubmissionKey {
		t.Fatalf("source identity: %v", err)
	}
}

func TestSmokeRunsTheFrozenEntryOffline(t *testing.T) {
	smoketest.Require(t)
	t.Chdir(project(t, "quickstart", false))
	t.Setenv("MYCE_TOKEN", "secret-token")
	if err := Smoke(t.Context(), "examples/quickstart.yaml", "", "", nil); err != nil {
		t.Fatal(err)
	}
	err := Smoke(t.Context(), "examples/quickstart.yaml", "", "", []string{"python3", "-c", "import socket; socket.create_connection(('1.1.1.1', 53), timeout=3)"})
	if err == nil {
		t.Fatal("smoke reached the network")
	}
}

func TestSmokeStagesSharedArchive(t *testing.T) {
	smoketest.Require(t)
	t.Chdir(project(t, "quickstart", false))
	t.Setenv("COPYFILE_DISABLE", "1") // Keep macOS extended attributes out of the fixture.
	if err := exec.Command("tar", "-czf", "seed.tar.gz", "-C", "examples/quickstart-input", "hello.txt").Run(); err != nil {
		t.Fatal(err)
	}
	const adapter = "examples/quickstart.yaml"
	b, err := os.ReadFile(adapter)
	if err != nil {
		t.Fatal(err)
	}
	const shared = "        shared_inputs:\n            gocache: {local: seed.tar.gz, archive: tar.gz, unpacked_bytes: 64}\n"
	entry := strings.Replace(string(b), "        checks:", shared+"        checks:", 1)
	if err := os.WriteFile(adapter, []byte(entry), 0600); err != nil {
		t.Fatal(err)
	}
	if err := Smoke(t.Context(), adapter, "", "", []string{"sh", "-c", `cmp hello.txt "$MYCE_INPUT_GOCACHE/hello.txt"`}); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(adapter, []byte(strings.Replace(entry, "unpacked_bytes: 64", "unpacked_bytes: 1", 1)), 0600); err != nil {
		t.Fatal(err)
	}
	if err := Smoke(t.Context(), adapter, "", "", []string{"true"}); err == nil {
		t.Fatal("smoke ignored the shared archive size limit")
	}
}

func TestConcurrentFreezeReconcilesKey(t *testing.T) {
	t.Chdir(project(t, "synth", true))
	type result struct {
		sub     contract.Submission
		release func()
		err     error
	}
	start, results := make(chan struct{}), make(chan result, 2)
	for range 2 {
		go func() {
			<-start
			sub, release, err := LockEntry(t.Context(), "", "", contract.Overrides{Key: "shared"})
			results <- result{sub, release, err}
		}()
	}
	close(start)
	first, second := <-results, <-results
	for _, got := range []result{first, second} {
		if got.release != nil {
			t.Cleanup(got.release)
		}
		if got.err != nil {
			t.Error(got.err)
		}
	}
	if t.Failed() {
		return
	}
	if first.sub.Receipt != second.sub.Receipt || first.sub.Source != second.sub.Source {
		t.Fatal("concurrent freezes published different staging for the same key")
	}
	if err := RecordJob(first.sub.Receipt, contract.Job{ID: "shared-job", State: contract.StateQueued}); err != nil {
		t.Fatal(err)
	}
	first.release()
	if _, err := os.Stat(second.sub.Source); err != nil {
		t.Fatal(err)
	}
	second.release()
	if _, err := os.Stat(first.sub.Source); !os.IsNotExist(err) {
		t.Fatalf("acknowledged staging still exists: %v", err)
	}
	stages, err := filepath.Glob(filepath.Join(".mycelium", "receipts", ".freeze-*"))
	if err != nil || len(stages) != 0 {
		t.Fatalf("unpublished freezes remain: %v %v", stages, err)
	}
}

func TestCheckRefusesMisspelledFailureReportFields(t *testing.T) {
	documents := []struct{ yaml, section string }{
		{"project: fixture\nrun: {command: [true]}\nadvanced:\n  keep_on_failure: [run.log, {path: junit.xml, %s: pytest-junit}]\n", "keep_on_failure"},
		{"project: fixture\nentries:\n  test:\n    run: {command: [true]}\n    advanced:\n      keep_on_failure: [run.log, {path: junit.xml, %s: pytest-junit}]\n", "keep_on_failure"},
		{"project: fixture\nrun: {command: [true]}\ndiagnostics: {reports: [{path: junit.xml, %s: pytest-junit}]}\n", "diagnostics.reports"},
	}
	for i, doc := range documents {
		path := filepath.Join(t.TempDir(), fmt.Sprintf("spec-%d.yaml", i))
		for _, field := range []string{"formatt", "format"} {
			if err := os.WriteFile(path, []byte(fmt.Sprintf(doc.yaml, field)), 0600); err != nil {
				t.Fatal(err)
			}
			err := Check(path, "")
			if field == "formatt" {
				if err == nil || !strings.Contains(err.Error(), doc.section) || !strings.Contains(err.Error(), field) {
					t.Errorf("spec %d did not name %s.%s: %v", i, doc.section, field, err)
				}
			} else if err != nil {
				t.Errorf("spec %d rejected %q: %v", i, field, err)
			}
		}
	}
}

func TestEntryStartsInItsWorkdir(t *testing.T) {
	const adapter = "adapter.yaml"
	dir, _ := checkout(t, map[string]string{"web/page.txt": "hello\n", adapter: "project: p\nentries:\n" +
		"  run:\n    run: {command: [cmp, page.txt, ../web/page.txt], workdir: web}\n" +
		"  execution:\n    execution: {main: {command: [cmp, page.txt, ../web/page.txt], workdir: web}}\n"})
	t.Chdir(dir)
	sub, _ := freezeEntry(t, adapter, "run", contract.Overrides{})
	if sub.Spec.Run.Workdir != "web" {
		t.Fatalf("workdir: %q", sub.Spec.Run.Workdir)
	}
	smoketest.Require(t)
	for _, entry := range []string{"run", "execution"} {
		if err := Smoke(t.Context(), adapter, entry, "", nil); err != nil {
			t.Errorf("%s: %v", entry, err)
		}
	}
}
