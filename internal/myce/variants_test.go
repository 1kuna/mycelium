package myce

import (
	"errors"
	"maps"
	"runtime"
	"slices"
	"strings"
	"testing"
)

// localTarget is the exact target of a machine on this host's OS/arch.
func localTarget(platform string) ExecutionTarget {
	return ExecutionTarget{OS: runtime.GOOS, Arch: runtime.GOARCH, Platform: platform}
}

// frozenRecipe is a uv environment as the previous release froze it inside a
// registration: its lock bytes in the file store and its cache key fixed.
func frozenRecipe(t testing.TB, q *Queue, target ExecutionTarget) EnvironmentRecipe {
	t.Helper()
	r := EnvironmentRecipe{Backend: "uv", Python: "3.12", LockFile: "env/requirements.txt", Files: map[string][]byte{"requirements.txt": []byte("pip==24.0\n")}, Key: strings.Repeat("e", 64), Platform: target.Platform, Target: &target}
	q.fileLifecycle.RLock()
	defer q.fileLifecycle.RUnlock()
	if err := q.files.freezeRecipe(&r, nil); err != nil {
		t.Fatal(err)
	}
	return r
}

// legacyRegistration stores a previous-release registration with its frozen
// source, as an upgraded queue finds it, and returns it.
func legacyRegistration(t testing.TB, q *Queue, name, version string, variants ...legacyVariant) Extension {
	t.Helper()
	files := map[string][]byte{"run.sh": []byte("cat input > output\n"), "env/requirements.txt": []byte("pip==24.0\n")}
	e := Extension{Name: name, Version: version, Variants: variants, Outputs: []string{"output"}, DefaultClass: "experiment", SandboxDefault: true, Isolation: "unsandboxed", Reason: "fixture needs host files"}
	q.fileLifecycle.RLock()
	err := q.files.freezeFiles(&files, &e.FilesRef, "", nil)
	q.fileLifecycle.RUnlock()
	if err != nil {
		t.Fatal(err)
	}
	e.Digest = e.FilesRef.SHA256
	key := name + "@" + version
	if err := q.update(func() error {
		if q.s.Extensions == nil {
			q.s.Extensions = map[string]Extension{}
		}
		q.touchCatalog("extensions/" + key)
		q.s.Extensions[key] = e
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	return e
}

func cpuVariant(t testing.TB, q *Queue) legacyVariant {
	target := localTarget("cpu")
	return legacyVariant{
		References:   map[string]WorkReference{"extension:render": {InputShape: "page", Unit: "pages", Units: 1}},
		Target:       target,
		Environments: map[string]EnvironmentRecipe{"app": frozenRecipe(t, q, target)},
		Needs:        ResourceNeeds{CPUCores: 1, HostMemoryGB: 0.1},
		Execution:    ExecutionSpec{Main: ExecutionMember{Command: []string{"{env.app.python}", "{extension}/run.sh"}, Environment: "app"}},
		Setup:        []string{"sh", "{extension}/setup.sh", "{cache}"},
	}
}

// A job naming a previous-release registration keeps running for one release:
// the queue rewrites it into the entry job the registration describes, with
// the same environment keys, digest and work identity (MY-69).
func TestLegacyExtensionJobBecomesEntryJob(t *testing.T) {
	q, _ := fixture(t)
	e := legacyRegistration(t, q, "render", "2", cpuVariant(t, q))
	j := submit(t, q, Spec{Name: "page", Project: "consumer", Extension: "render@2", Workload: &Workload{InputShape: "page", Units: 1}})
	s := q.s.Jobs[j.ID].Spec
	if s.Work != "render" || s.workType() != "extension:render" || s.VariantDigest != e.Digest || s.SourceBundle == nil || *s.SourceBundle != *e.FilesRef {
		t.Fatalf("job did not become the registration's entry job: %+v", s)
	}
	v := s.variant(localTarget("cpu"))
	if v == nil || v.Environments["app"].Key != strings.Repeat("e", 64) || v.Reference == nil || v.Reference.InputShape != "page" {
		t.Fatal("variant lost its environment key or reference", v)
	}
	if got := v.Execution.Main.Command; !slices.Equal(got, []string{"{env.app.python}", "{source}/run.sh"}) || !slices.Equal(v.Setup, []string{"sh", "{source}/setup.sh", "{cache}"}) {
		t.Fatal("source placeholders not rewritten", got, v.Setup)
	}
	if s.Isolation != "unsandboxed" || s.Reason == "" || s.Outputs["output"] != "results" || s.Class != "experiment" {
		t.Fatalf("registration policy not carried over: %+v", s)
	}
	// Learned memory keeps the registration's digest and reference.
	m := cpuMachine("worker", "host", "cpu", 4, 16)
	m.CapabilityProfile.OS, m.CapabilityProfile.Arch = runtime.GOOS, runtime.GOARCH
	key, ref := pooledEvidenceReference(q.s.Jobs[j.ID], &m)
	if ref.InputShape != "page" || key.Family != identityHash(struct{ Extension, Work string }{e.Digest, "extension:render"}) {
		t.Fatal("learned-memory identity changed", key, ref)
	}
}

func TestRetiredSelectorsGetTheConvertCommand(t *testing.T) {
	q, _ := fixture(t)
	legacyRegistration(t, q, "flat", "1") // no exact variants
	for name, s := range map[string]Spec{
		"kind":    {Name: "k", Project: "consumer", Kind: "sample"},
		"unknown": {Name: "u", Project: "consumer", Extension: "missing@1"},
		"flat":    {Name: "f", Project: "consumer", Extension: "flat@1"},
		"check":   {Name: "c", Project: "consumer", Extension: "flat@1", ExtensionCheck: map[string]any{"work": "kind:sample"}},
	} {
		_, err := q.Submit(s)
		var h *HTTPError
		if !errors.As(err, &h) || h.Code != "extension_retired" || !strings.Contains(h.Message, "myce adapter convert --extension") {
			t.Errorf("%s: want extension_retired with the convert command, got %v", name, err)
		}
	}
}

// Production approvals stay keyed by work identity and machine kind: the
// translated job runs on the approved kind and is held on any other.
func TestParityApprovalsCarryOverToEntryJobs(t *testing.T) {
	q, _ := fixture(t)
	legacyRegistration(t, q, "render", "2", cpuVariant(t, q))
	approved := ExecutionTarget{OS: runtime.GOOS, Arch: runtime.GOARCH, Platform: "cpu"}
	other := approved
	other.Arch = "other-arch"
	kind, _ := exactKind(approved)
	if err := q.update(func() error {
		q.s.ParityKinds = &parityKindStore{Projects: map[string]map[string][]ParityApproval{"consumer": {"extension:render": {{Kind: kind, Evidence: ParityEvidence{Migrated: true}}}}}}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	j := q.s.Jobs[submit(t, q, Spec{Name: "page", Project: "consumer", Class: "production", Priority: "production", Extension: "render@2"}).ID]
	onApproved := cpuMachine("approved", "approved-host", "cpu", 4, 16)
	onApproved.CapabilityProfile.OS, onApproved.CapabilityProfile.Arch = approved.OS, approved.Arch
	if h := q.variantParityHold(j, &onApproved); h != nil || jobVariant(j, &onApproved) == nil {
		t.Fatal("approved kind held or unmatched", h)
	}
	onOther := onApproved
	onOther.CapabilityProfile = &CapabilityProfile{OS: other.OS, Arch: other.Arch}
	if h := q.variantParityHold(j, &onOther); h == nil || h.Kind != productionParityHostHold {
		t.Fatal("unapproved kind not held", h)
	}
	// Approvals are untouched by translation.
	if got := q.projectParityRecord("consumer").Kinds["extension:render"]; len(got) != 1 || got[0].Kind != kind {
		t.Fatal("parity data changed", got)
	}
}

// An entry with several variants needs an approval before production runs on
// a kind; a single variant runs where it matches unless a list constrains it.
func TestSeveralVariantsNeedProductionParity(t *testing.T) {
	q, _ := fixture(t)
	gpu := cpuVariant(t, q)
	gpu.Target = localTarget("cuda")
	legacyRegistration(t, q, "render", "3", cpuVariant(t, q), gpu)
	j := q.s.Jobs[submit(t, q, Spec{Name: "page", Project: "consumer", Class: "production", Priority: "production", Extension: "render@3"}).ID]
	m := cpuMachine("worker", "host", "cpu", 4, 16)
	m.CapabilityProfile.OS, m.CapabilityProfile.Arch = runtime.GOOS, runtime.GOARCH
	if h := q.variantParityHold(j, &m); h == nil || h.Kind != "production_parity" {
		t.Fatal("multi-variant production ran without an approval", h)
	}
	experiment := q.s.Jobs[submit(t, q, Spec{Name: "trial", Project: "consumer", Extension: "render@3"}).ID]
	if h := q.variantParityHold(experiment, &m); h != nil {
		t.Fatal("non-production held for parity", h)
	}
}

// A previous-release worker cannot lower variants, so variant jobs wait for
// an upgraded worker during a rolling upgrade instead of failing there.
func TestVariantJobsNeedAnUpgradedWorker(t *testing.T) {
	q, _ := fixture(t)
	legacyRegistration(t, q, "render", "2", cpuVariant(t, q))
	j := q.s.Jobs[submit(t, q, Spec{Name: "page", Project: "consumer", Extension: "render@2"}).ID]
	old := cpuMachine("old", "old-host", "cpu", 4, 16)
	old.CapabilityProfile.OS, old.CapabilityProfile.Arch = runtime.GOOS, runtime.GOARCH
	old.Capabilities = slices.DeleteFunc(slices.Clone(old.Capabilities), func(c string) bool { return c == entryVariantsCapability })
	if h := workerCapabilityHold(j.Spec, &old); h == nil || h.Detail != entryVariantsCapability {
		t.Fatal("previous-release worker accepted a variant job", h)
	}
	current := old
	current.Capabilities = append(slices.Clone(old.Capabilities), entryVariantsCapability)
	if h := workerCapabilityHold(j.Spec, &current); h != nil {
		t.Fatal("upgraded worker held", h)
	}
}

// Jobs the previous release stored with a registration, live or retained,
// translate at load from their own frozen copy; a queued job that cannot
// translate fails with the convert command instead of waiting unrunnable.
func TestStoredLegacyJobsTranslateAtLoad(t *testing.T) {
	q, clock := fixture(t)
	e := legacyRegistration(t, q, "render", "2", cpuVariant(t, q))
	if err := q.update(func() error {
		for id, state := range map[string]string{"live": "queued", "retained": "succeeded", "kind": "queued"} {
			j := &Job{ID: id, State: state, Queued: clock.Now(), Spec: Spec{Name: id, Project: "consumer", Extension: "render@2", ExtensionDigest: e.Digest}, LegacyExtensions: []Extension{e}, LegacyExtension: &legacySelection{Digest: e.Digest}}
			if id == "kind" {
				j.Spec = Spec{Name: id, Project: "consumer", Kind: "sample"}
			}
			q.putJob(id, j)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	q = reopenQueue(t, q, clock)
	for _, id := range []string{"live", "retained"} {
		s := q.s.Jobs[id].Spec
		if s.Work != "render" || s.VariantDigest != e.Digest || len(s.Variants) != 1 || q.s.Jobs[id].LegacyExtensions != nil {
			t.Fatalf("%s not translated: %+v", id, s)
		}
	}
	if j := q.s.Jobs["kind"]; j.State != "failed" || !strings.Contains(j.Reason, "myce adapter convert") {
		t.Fatalf("untranslatable job: %s %q", j.State, j.Reason)
	}
	// Persisted: a second restart reads the translated job.
	q = reopenQueue(t, q, clock)
	if q.s.Jobs["live"].Spec.Work != "render" {
		t.Fatal("translation not persisted")
	}
}

func registrationFolder(target ExecutionTarget, extra string) map[string][]byte {
	return map[string][]byte{
		"extension.yaml": []byte(`name: render
version: '307'
purpose: Render pieces
isolation: unsandboxed
reason: needs host fonts
default_class: experiment
outputs: [result.json]
` + extra + `variants:
  - target: {os: ` + target.OS + `, arch: ` + target.Arch + `, platform: ` + target.Platform + `}
    references:
      extension:render: {input_shape: page, unit: pages, units: 1}
    environments:
      app: {backend: uv, python: '3.12', lock_file: env/requirements.txt}
    needs: {cpu_cores: 1, memory_gb: 1}
    execution:
      main: {command: ['{env.app.python}', '{extension}/run.py'], environment: app}
    check: ['{env.app.python}', '{extension}/check.py']
    baselines:
      extension:render: {input: in.json, output: out.json, measure: exact, native: fixture, variation: exact}
`),
		"run.py": []byte("print('ok')\n"), "check.py": []byte(""), "in.json": []byte("{}"), "out.json": []byte("{}"), "env/requirements.txt": []byte("pip==24.0\n"),
	}
}

// For one release a translatable registration is stored, with the
// extension_deprecated finding, and jobs naming it run as entry jobs.
func TestTranslatableRegistrationIsKeptForOneRelease(t *testing.T) {
	q, _ := fixture(t)
	files := registrationFolder(localTarget("cpu"), "")
	got, err := q.RegisterLegacyExtension(files)
	if err != nil || !got.OK || got.Finding != "extension_deprecated" || len(got.Warnings) != 1 || !strings.Contains(got.Warnings[0], "myce adapter convert --extension") {
		t.Fatalf("registration: %+v %v", got, err)
	}
	e := q.s.Extensions["render@307"]
	if e.FilesRef == nil || e.Digest == "" || len(e.Variants) != 1 || e.Variants[0].Environments["app"].FilesRef == nil {
		t.Fatalf("registration not frozen: %+v", e)
	}
	key := e.Variants[0].Environments["app"].Key
	j := q.s.Jobs[submit(t, q, Spec{Name: "page", Project: "consumer", Extension: "render@307"}).ID]
	if j.Spec.Work != "render" || j.Spec.VariantDigest != e.Digest || j.Spec.Variants[0].Environments["app"].Key != key {
		t.Fatalf("job did not translate from the new registration: %+v", j.Spec)
	}
	if again, err := q.RegisterLegacyExtension(files); err != nil || !again.OK {
		t.Fatal("identical re-add refused", err)
	}
	changed := maps.Clone(files)
	changed["run.py"] = []byte("print('changed')\n")
	var h *HTTPError
	if _, err := q.RegisterLegacyExtension(changed); !errors.As(err, &h) || h.Code != "extension_version_conflict" {
		t.Fatal("changed bytes under a frozen version accepted", err)
	}
}

func TestUntranslatableRegistrationGetsTheConvertCommand(t *testing.T) {
	q, _ := fixture(t)
	assets := registrationFolder(localTarget("cpu"), "assets: {model.bin: {sha256: "+strings.Repeat("a", 64)+", size_bytes: 1}}\n")
	flat := map[string][]byte{"extension.yaml": []byte("name: flat\nversion: '1'\npurpose: p\nplatforms: [cpu]\nkinds: [sample]\nmemory_gb: 1\nrun: [sh, run.sh]\n"), "run.sh": []byte("")}
	for name, files := range map[string]map[string][]byte{"assets": assets, "flat": flat} {
		_, err := q.RegisterLegacyExtension(files)
		var h *HTTPError
		if !errors.As(err, &h) || h.Code != "extension_retired" || !strings.Contains(h.Message, "myce adapter convert --extension") {
			t.Errorf("%s: want extension_retired with the convert command, got %v", name, err)
		}
	}
	if len(q.s.Extensions) != 0 {
		t.Fatal("refused registration stored")
	}
}
