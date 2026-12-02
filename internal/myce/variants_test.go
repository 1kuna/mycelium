package myce

import (
	"errors"
	"fmt"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"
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
	if frozen := q.s.Jobs[j.ID].LegacyExtensions; len(frozen) != 1 || frozen[0].Digest != e.Digest || s.ExtensionDigest != e.Digest {
		t.Fatal("submit-time translation dropped the rollback payload", frozen)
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
		"check":   {Name: "c", Project: "consumer", Extension: "flat@1", ExtensionCheck: &retiredCheck{Work: "kind:sample"}},
		"program": {Name: "p", Project: "consumer", Program: &retiredProgram{Type: "python", File: "main.py"}},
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
		if s.Work != "render" || s.VariantDigest != e.Digest || len(s.Variants) != 1 {
			t.Fatalf("%s not translated: %+v", id, s)
		}
		// Review round 1, finding 3: the previous release's frozen copy and
		// selector stay for one release, so a queue-only rollback still places it.
		if j := q.s.Jobs[id]; len(j.LegacyExtensions) != 1 || j.LegacyExtensions[0].Digest != e.Digest || s.Extension != "render@2" || s.ExtensionDigest != e.Digest {
			t.Fatalf("%s lost its rollback payload: %+v", id, j.LegacyExtensions)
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

func variantWorker(id string, upgraded bool) Machine {
	m := cpuMachine(id, id+"-host", "cpu", 4, 16)
	m.CapabilityProfile.OS, m.CapabilityProfile.Arch = runtime.GOOS, runtime.GOARCH
	m.Environments = []string{strings.Repeat("e", 64)} // cpuVariant's prepared environment
	if !upgraded {
		m.Capabilities = slices.DeleteFunc(slices.Clone(m.Capabilities), func(c string) bool { return c == entryVariantsCapability })
	}
	return m
}

// Review round 1, finding 1: during a queue-first upgrade, an unstarted offer
// that a previous-release worker cannot run is released without spending an
// infrastructure retry, never replayed to it, and waits for an upgraded worker.
func TestOldWorkerOfferReleasesWithoutRetryCharge(t *testing.T) {
	// Previous-release CPU workers report devices: [] and take the device
	// check-in branch; GPU-less fixtures without devices take the other one.
	for _, path := range []string{"replay", "inventory replay", "held report", "launch", "started", "native custody", "refusal"} {
		t.Run(path, func(t *testing.T) {
			q, clock := fixture(t)
			legacyRegistration(t, q, "render", "2", cpuVariant(t, q))
			id := submit(t, q, Spec{Name: "page", Project: "consumer", Class: "production", Priority: "production", Extension: "render@2"}).ID
			upgraded := variantWorker("worker", true)
			offered := assignedJob(machineCheck(t, q, upgraded))
			if offered == nil || offered.ID != id {
				t.Fatal("no offer")
			}
			clock.Advance(q.s.Jobs[id].StartWindow - time.Second) // most of the first window spent
			// The same worker comes back on the previous release (an upgrade
			// rollback of the worker, or an offer stored before the upgrade).
			old := variantWorker("worker", false)
			old.Session = upgraded.Session
			if err := q.update(func() error {
				q.touchMachine(old.ID).Capabilities = slices.Clone(old.Capabilities)
				q.s.Jobs[id].InfrastructureRetries = 2 // a retry charge would now fail it
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			if path != "replay" {
				old.Devices = []MachineDevice{}
			}
			stopped := func(reply Reply) {
				t.Helper()
				for _, a := range reply.Attempts {
					if a.ID == id && (a.Job != nil || !a.Stop) {
						t.Fatalf("translated offer handed to a previous-release worker: %+v", a)
					}
				}
				if q.s.Jobs[id].State != "stopping" || q.s.Jobs[id].StartedAt != nil {
					t.Fatalf("unstarted attempt kept on a previous-release worker: %s", q.s.Jobs[id].State)
				}
				// upgrade_drain is a planned stop the previous release also
				// charges nothing for, so a queue-only rollback before the
				// release settles requeues the job instead of failing it.
				if c := currentAttemptCopy(q.s.Jobs[id]); c == nil || c.StopCause != causeUpgrade {
					t.Fatalf("release recorded a stop cause the previous release would charge: %+v", c)
				}
				// A revoked offer is not a failed start: a full window again.
				if j := q.s.Jobs[id]; !j.Spec.StartBy.Equal(clock.Now().Add(j.StartWindow)) {
					t.Fatalf("revoked offer kept the spent start window: %v", j.Spec.StartBy.Sub(clock.Now()))
				}
			}
			switch path {
			case "replay", "inventory replay":
				stopped(machineCheck(t, q, old))
				finishInterrupted(t, q, offered)
			case "held report":
				reply, err := q.Checkin(Checkin{Machine: old, AttemptProtocol: keyedAttemptProtocol, Attempts: []AttemptReport{{Execution: Execution{ID: id, Attempt: offered.Attempt}, Session: offered.Session}}})
				if err != nil {
					t.Fatal(err)
				}
				stopped(reply)
				finishInterrupted(t, q, offered)
			case "launch":
				if err := q.AuthorizeLaunch(HostLaunch{Machine: old.ID, Session: old.Session, Kind: "batch", Key: id, Attempt: fmt.Sprint(offered.Attempt)}); err == nil {
					t.Fatal("previous-release worker passed the launch gate for a translated job")
				}
				stopped(Reply{})
				finishInterrupted(t, q, offered)
			case "started", "native custody":
				r := Result{Execution: Execution{ID: id, Attempt: offered.Attempt}, Machine: old.ID, Session: offered.Session}
				err := q.Started(r)
				if path == "native custody" {
					err = q.NativeCustody(nativeLaunchCustody{ProcessID: "p", CustodyID: "c", Phase: "reserved"}.report(r))
				}
				if err == nil {
					t.Fatalf("previous-release worker passed %s for a translated job", path)
				}
				stopped(Reply{})
				finishInterrupted(t, q, offered)
			default:
				r := result(offered, false)
				r.Interrupted, r.ExtensionUnavailable = true, true
				if err := q.Complete(r); err != nil {
					t.Fatal(err)
				}
			}
			j := q.s.Jobs[id]
			if j.State != "queued" || j.InfrastructureRetries != 2 {
				t.Fatalf("old-worker refusal charged a retry: %s retries=%d reason=%q", j.State, j.InfrastructureRetries, j.Reason)
			}
			if h := workerCapabilityHold(j.Spec, &old); h == nil || h.Detail != entryVariantsCapability {
				t.Fatal("requeued job not held for an upgraded worker", h)
			}
			if again := assignedJob(machineCheck(t, q, upgraded)); again == nil || again.ID != id {
				t.Fatal("upgraded worker did not get the requeued job")
			}
		})
	}
}

// Review round 4: while only previous-release workers could run it, a
// translated production job waits for an upgraded worker without spending its
// relative start window. A caller's absolute start_by still binds.
func TestCapabilityPendingKeepsStartWindow(t *testing.T) {
	for _, absolute := range []bool{false, true} {
		t.Run(fmt.Sprint("absolute=", absolute), func(t *testing.T) {
			q, clock := fixture(t)
			legacyRegistration(t, q, "render", "2", cpuVariant(t, q))
			old := variantWorker("worker", false)
			old.Devices = []MachineDevice{}
			machineCheck(t, q, old)
			s := Spec{Name: "render", Project: "consumer", Priority: "production", Extension: "render@2"}
			if absolute {
				at := clock.Now().Add(ProductionStartTimeout)
				s.StartBy = &at
			}
			id := submit(t, q, s).ID
			if offer := assignedJob(machineCheck(t, q, old)); offer != nil {
				t.Fatal("previous-release worker got a variant offer")
			}
			clock.Advance(q.s.Jobs[id].Spec.StartBy.Sub(clock.Now()) + time.Second)
			machineCheck(t, q, old)
			if absolute {
				if j := job(t, q, id); j.State != "failed" {
					t.Fatalf("absolute start_by did not bind: %s", j.State)
				}
				return
			}
			if j := job(t, q, id); j.State != "queued" {
				t.Fatalf("capability wait spent the start window: %s %q", j.State, j.Reason)
			}
			upgraded := variantWorker("worker", true)
			upgraded.Devices = []MachineDevice{}
			if offer := assignedJob(machineCheck(t, q, upgraded)); offer == nil || offer.ID != id {
				t.Fatal("upgraded worker did not get the waiting job")
			}
		})
	}
}

// Review round 4: a fleet upgrade does not wait on production work that only
// waits for this host's upgrade.
func TestFleetUpgradeSkipsCapabilityPendingJob(t *testing.T) {
	q, clock, _ := fleetFixture(t, "queue")
	legacyRegistration(t, q, "render", "2", cpuVariant(t, q))
	old := variantWorker("worker", false)
	old.Devices = []MachineDevice{}
	old.Fleet = fleetTestProof(clock, old.Session, 200, false)
	machineCheck(t, q, old)
	id := submit(t, q, Spec{Name: "render", Project: "consumer", Priority: "production", Extension: "render@2"}).ID
	if blocker := q.productionDrainBlocker(old.HostID); blocker != "" {
		t.Fatalf("capability-pending job blocks the drain: %s", blocker)
	}
	if _, err := q.StartFleetUpgrade(FleetUpgradeRequest{Host: old.HostID}); err != nil {
		t.Fatal(err)
	}
	fleetTick(t, q)
	q.mu.Lock()
	for _, h := range q.s.FleetUpgrade.Hosts {
		if h.Host == old.HostID && strings.Contains(h.Wait, "open production work") {
			t.Errorf("upgrade waits on the job that waits for it: %q", h.Wait)
		}
	}
	q.mu.Unlock()
	clock.Advance(job(t, q, id).Spec.StartBy.Sub(clock.Now()) + time.Second)
	old.Fleet = fleetTestProof(clock, old.Session, 200, false)
	machineCheck(t, q, old)
	if j := job(t, q, id); j.State != "queued" {
		t.Fatalf("job failed while the upgrade was pending: %s %q", j.State, j.Reason)
	}
}

// A partial sweep removes the setup marker before any output, so setup runs
// again rather than vouching for output the sweep already removed.
func TestPartialCacheSweepRerunsSetup(t *testing.T) {
	if runtime.GOOS != "darwin" {
		t.Skip("an immutable file (chflags) makes the sweep stop partway")
	}
	setWorkerSession(t)
	source := t.TempDir()
	j := Job{Spec: Spec{Work: "render", Variants: []Variant{{Target: localTarget("cpu"), Execution: ExecutionSpec{Main: ExecutionMember{Command: []string{"true"}}},
		Setup: []string{"sh", "-ec", `echo run >> "$1"; for i in $(seq 32); do [ -e "$2-$i" ] || echo kept > "$2-$i"; done`, "setup", "{source}/runs", "{cache}/out"}}}}}
	runs := filepath.Join(source, "runs") // outside the swept cache
	// The sweep removes entries in directory order. Jam it on an output that
	// comes before the marker, so only marker-first removal drops the marker.
	var w Worker
	var root, cache, kept string
	var env map[string]string
	for range 8 {
		_ = os.Remove(runs)
		root = t.TempDir()
		w = Worker{Machine: variantWorker("worker", true), ExtensionRoot: root}
		cache = variantCache(root, j.Spec, "cpu")
		if err := os.MkdirAll(cache, 0700); err != nil {
			t.Fatal(err)
		}
		env = map[string]string{"MYCE_SOURCE_DIR": source, "MYCE_CACHE_DIR": cache}
		if err := w.runVariantSetup(t.Context(), &j, env); err != nil {
			t.Fatal(err)
		}
		dir, err := os.Open(cache)
		if err != nil {
			t.Fatal(err)
		}
		names, err := dir.Readdirnames(-1)
		dir.Close()
		if err != nil {
			t.Fatal(err)
		}
		for _, name := range names {
			if strings.HasPrefix(name, ".setup-") {
				break
			}
			if strings.HasPrefix(name, "out-") {
				kept = filepath.Join(cache, name)
				break
			}
		}
		if kept != "" {
			break
		}
	}
	if kept == "" {
		t.Fatal("directory order put the marker before every output in every try")
	}
	if out, err := exec.Command("/usr/bin/chflags", "uchg", kept).CombinedOutput(); err != nil {
		t.Fatal(err, string(out))
	}
	t.Cleanup(func() { _ = exec.Command("/usr/bin/chflags", "nouchg", kept).Run() })
	candidates, err := variantCacheCandidates(root)(t.Context())
	if err != nil || len(candidates.entries) != 1 {
		t.Fatal("expected one sweepable cache", err)
	}
	if _, err := candidates.entries[0].evict(t.Context(), diskCacheEviction(0)); err == nil {
		t.Fatal("expected the sweep to stop partway")
	}
	if err := w.runVariantSetup(t.Context(), &j, env); err != nil {
		t.Fatal(err)
	}
	if got, err := os.ReadFile(runs); err != nil || string(got) != "run\nrun\n" {
		t.Fatalf("setup did not run again after a partial sweep: %q %v", got, err)
	}
}

// A previous-release worker that already started its attempt keeps it.
func TestOldWorkerStartedAttemptStays(t *testing.T) {
	q, _ := fixture(t)
	legacyRegistration(t, q, "render", "2", cpuVariant(t, q))
	id := submit(t, q, Spec{Name: "page", Project: "consumer", Class: "production", Priority: "production", Extension: "render@2"}).ID
	upgraded := variantWorker("worker", true)
	offered := assignedJob(machineCheck(t, q, upgraded))
	if offered == nil || offered.ID != id {
		t.Fatal("no offer")
	}
	old := variantWorker("worker", false)
	old.Session, old.Devices = upgraded.Session, []MachineDevice{}
	reply, err := q.Checkin(Checkin{Machine: old, AttemptProtocol: keyedAttemptProtocol, Attempts: []AttemptReport{{Execution: Execution{ID: id, Attempt: offered.Attempt}, Session: offered.Session, Started: true}}})
	if err != nil {
		t.Fatal(err)
	}
	if len(reply.Attempts) != 1 || reply.Attempts[0].Stop || q.s.Jobs[id].State != "running" {
		t.Fatalf("started attempt lost its worker: %+v %s", reply.Attempts, q.s.Jobs[id].State)
	}
}

// Review round 1, finding 2: an identical keyed submission from a previous
// release fingerprints to the same bytes, so a lost-ack replay returns the
// committed job. The hashes were computed by the previous release.
func TestLegacySubmissionFingerprintIsStable(t *testing.T) {
	d := time.Date(2026, 12, 2, 8, 0, 0, 0, time.UTC)
	for want, s := range map[string]Spec{
		"7d378faf79772a0122983c10b9c83df0fb97c589299c13b1672da7c8a9db304b": {Name: "queued", Project: "review", Priority: "production", Extension: "review-render@1", SubmissionKey: "queued", Workload: &Workload{InputShape: "page", Units: 1}},
		"5864b4c2ca398b383cd737688c1bf5e35089f7edcf0d0b52e1c9e98514911f09": {Name: "piece", Project: "consumer", Class: "production", Extension: "render@2", ExtensionDigest: "abc", Args: []string{"--x"}, Inputs: map[string]string{"a": "b"}, Files: FileManifest{"in": {SHA256: "aa", SizeBytes: 1}}, StartBy: &d, FanOut: &FanOut{Pieces: []FanOutPiece{{Key: "k", Args: []string{"1"}}}, MaxConcurrency: 2}},
		// Round 2: retired selectors keep their previous shapes and order.
		"c64b66835babeaf51e06fb8e5af2372994df385bb9003d4ea0d76c24bbaa5c77": {Name: "old-program", Project: "review", Priority: "experiment", Files: FileManifest{"main.py": {SHA256: "aa", SizeBytes: 1}}, SubmissionKey: "old-program", Program: &retiredProgram{Type: "python", File: "main.py", Args: []string{"hello"}}},
		"68de8c969943127fb5f0f86ff2c8dc62ed9fd66f1e1843c96cb381b1ee921031": {Name: "old-check", Project: "review", Priority: "experiment", SubmissionKey: "old-check", Extension: "review-render@1", ExtensionDigest: "abc", AllowedMachines: []string{"m1"}, ExtensionCheck: &retiredCheck{Work: "extension:review-render", Directory: "/fixture", Timeout: "5s", Reserve: &ReservationOptions{ID: "r", Selector: "s", Owner: "o", Reason: "x", MaxLifetime: "1h"}}},
	} {
		if got, err := submissionFingerprint(s); err != nil || got != want {
			t.Errorf("fingerprint changed for %s: %s (%v)", s.Name, got, err)
		}
	}
	q, _ := fixture(t)
	legacyRegistration(t, q, "render", "2", cpuVariant(t, q))
	s := Spec{Name: "page", Project: "consumer", Extension: "render@2", SubmissionKey: "page"}
	first := submit(t, q, s)
	again := submit(t, q, s)
	if again.ID != first.ID || !again.SubmissionReused {
		t.Fatal("identical keyed submission did not replay", again.ID, first.ID)
	}
}
