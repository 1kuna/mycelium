package myce

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

func TestToolsPreparedEnvironmentInventory(t *testing.T) {
	q, _ := fixture(t)
	m := machine("worker", "cpu")
	m.ToolInventory = map[string][]string{"": {"git"}, "runtime-key": {"node", "python3.12"}}
	m.Environments = []string{"runtime-key"}
	m.EnvironmentBuilder = true
	s := cpuSpec(1, 1)
	s.Environment = Environment{Name: "runtime"}
	s.Needs.Tools = []string{"node", "python3.12"}
	j := &Job{Spec: s, EnvironmentRecipes: map[string]EnvironmentRecipe{"cpu": {Key: "runtime-key"}}}
	if !toolsFit(j, &m) {
		t.Fatal("prepared environment tools ignored")
	}
	m.ToolInventory["runtime-key"] = []string{"python3.12"}
	if toolsFit(j, &m) || !strings.Contains((*Queue)(nil).targetFitReason("tools", j, &m), "node") {
		t.Fatal("missing prepared tool admitted")
	}
	// Cold recipes can prepare, then the very same placement predicate rechecks.
	m.Environments = nil
	if !toolsFit(j, &m) {
		t.Fatal("cold environment cannot prepare")
	}
	check(t, q, m, nil)
}

func TestToolsLaunchRechecksEffectivePath(t *testing.T) {
	w := recoveryWorker(t)
	w.HostMemorySource = func(context.Context) (float64, error) { return 64, nil }
	w.Machine.HostMemoryMeasured = true
	w.Machine.HostAvailableMemoryGB, w.Machine.FreeHostMemoryGB = 64, 64
	store, err := w.openStore()
	if err != nil {
		t.Fatal(err)
	}
	defer store.close()
	store.state.Session = w.Machine.Session
	marker := filepath.Join(t.TempDir(), "started")
	j := recoveryJob(t, []string{"sh", "-c", "touch \"$MARKER\""})
	j.Spec.Run.Env = map[string]string{"MARKER": marker}
	j.Spec.Needs.Tools = []string{"myce-missing-python3.12", "myce-missing-node"}
	w = workerWithPreparedCheckpoint(t, w, store, j)
	p, err := startAfterFixtureInputs(t, w, store, j)
	if p != nil || err == nil {
		t.Fatalf("missing tools launched: %v %v", p, err)
	}
	if _, err := os.Stat(marker); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("payload started")
	}
	r := startFailureOutcome(result(&j, false), err)
	cause := safeRuntimeCause(r.ExecutionCause)
	if cause == nil || cause.Class != "tools_missing" || !strings.Contains(cause.String(), "myce-missing-node") || cause.Host != w.Machine.ID {
		t.Fatalf("lost tool diagnostic: %+v %v", r, err)
	}
}

func TestToolsInventoryAndValidation(t *testing.T) {
	root := t.TempDir()
	for _, name := range []string{"node", "python3.12"} {
		if err := os.WriteFile(filepath.Join(root, name), []byte("#!/bin/sh\nexit 0\n"), 0700); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(filepath.Join(root, "not-executable"), nil, 0600); err != nil {
		t.Fatal(err)
	}
	names, _ := environmentTools(map[string]string{"PATH": root})
	if !slices.Equal(names, []string{"node", "python3.12"}) {
		t.Fatal(names)
	}
	if missing := missingExecutableTools([]string{"node", "git"}, root); !slices.Equal(missing, []string{"git"}) {
		t.Fatal(missing)
	}
	s := cpuSpec(1, 1)
	s.Needs.Tools = []string{"python3.12", "node", "npm", "npx", "git"}
	if err := s.Validate(); err != nil {
		t.Fatal(err)
	}
	s.Needs.Tools = []string{"../private/tool"}
	if err := s.Validate(); err == nil {
		t.Fatal("tool path accepted")
	}
}

func TestToolsUsabilityProbes(t *testing.T) {
	root, later := t.TempDir(), t.TempDir()
	write := func(dir, name, body string) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(dir, name), []byte("#!/bin/sh\n"+body), 0700); err != nil {
			t.Fatal(err)
		}
	}
	// A later healthy executable must not hide the first, broken PATH shim.
	write(later, "xcodebuild", "exit 0\n")
	write(root, "xcodebuild", `[ "$1" = -version ] || exit 9
[ "${MYCE_TOKEN+x}" != x ] || exit 10
case "$DEVELOPER_DIR" in
  full) printf 'Xcode test\n'; exit 0 ;;
  clt) printf "%s\n" "xcode-select: error: tool 'xcodebuild' requires Xcode, but active developer directory '/synthetic/private/CLT' is a command line tools instance" >&2 ;;
  invalid) printf "%s\n" "xcrun: error: invalid DEVELOPER_DIR path (/synthetic/private/Developer)" >&2 ;;
  *) printf "%s\n" "unexpected tool failure at /synthetic/private" >&2 ;;
esac
exit 1
`)
	write(root, "xcrun", "[ \"$1\" = --version ] || exit 9\nexit 0\n")
	write(root, "custom-tool", "exit 1\n") // Unknown CLIs have no generic safe health command.
	t.Setenv("MYCE_TOKEN", "test-only-not-a-fleet-credential")
	t.Setenv("PATH", root+string(os.PathListSeparator)+later)
	for developer, wantIssue := range map[string]darwinDeveloperToolIssue{
		"clt": darwinCommandLineTools, "invalid": darwinInvalidDeveloperDirectory, "unknown": "", "full": "",
	} {
		t.Run(developer, func(t *testing.T) {
			env := jobBaseEnvironment()
			env["DEVELOPER_DIR"] = developer
			inventory, issue := environmentTools(env)
			if issue != wantIssue || strings.Contains(issue.reason(), "/synthetic/private") {
				t.Fatalf("expected a sanitized %q observation, got %q", wantIssue, issue)
			}
			m := machine("worker", "cpu")
			m.ToolInventory = map[string][]string{"": inventory}
			j := &Job{Spec: cpuSpec(1, 1)}
			j.Spec.Needs.Tools = []string{"xcodebuild", "xcrun"}
			if toolsFit(j, &m) != (developer == "full") {
				t.Fatal("placement disagrees with tool usability", inventory)
			}
			if !slices.Contains(inventory, "xcrun") || !slices.Contains(inventory, "custom-tool") {
				t.Fatal("unrelated tools lost", inventory)
			}
			if slices.Contains(inventory, "xcodebuild") != (developer == "full") {
				t.Fatal("inventory disagrees with launcher usability", inventory)
			}
		})
	}
	// Native inventory uses the same filtered environment as jobs; an inherited
	// DEVELOPER_DIR cannot qualify a tool whose normal launcher probe fails.
	t.Setenv("DEVELOPER_DIR", "full")
	names, issue := environmentTools(jobBaseEnvironment())
	if issue != "" || slices.Contains(names, "xcodebuild") {
		t.Fatal("worker-only developer selection qualified payload tools")
	}
}

// Undeclared prerequisites inside arbitrary scripts remain the author's
// responsibility, but conventional shell missing-command exits are actionable.
func TestToolsPresentLaunchAndMissingCommandDiagnostic(t *testing.T) {
	w := recoveryWorker(t)
	w.HostMemorySource = func(context.Context) (float64, error) { return 64, nil }
	w.Machine.HostMemoryMeasured = true
	w.Machine.HostAvailableMemoryGB, w.Machine.FreeHostMemoryGB = 64, 64
	store, err := w.openStore()
	if err != nil {
		t.Fatal(err)
	}
	defer store.close()
	store.state.Session = w.Machine.Session
	j := recoveryJob(t, []string{"sh", "-c", "myce-intentionally-absent-tool"})
	j.Spec.Needs.Tools = []string{"sh"}
	w = workerWithPreparedCheckpoint(t, w, store, j)
	p, err := startAfterFixtureInputs(t, w, store, j)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { p.stop(w.Clock.Now(), 0, true) })
	var r Result
	await(t, func() bool {
		select {
		case f := <-p.done:
			if f.err != nil {
				t.Fatal(f.err)
			}
			r = f.result
			return true
		default:
			return false
		}
	})
	cause := safeRuntimeCause(r.ExecutionCause)
	if r.Success || cause == nil || cause.ExitCode == nil || *cause.ExitCode != 127 || !strings.Contains(cause.String(), "declare prerequisites in needs.tools") {
		t.Fatalf("silent missing command: %+v", r)
	}
}

func TestToolsVariantValidationAndCallerRequirements(t *testing.T) {
	e := compositionExtension(t, false)
	e.Variants[0].Needs.Tools = []string{"../private/tool"}
	if err := e.validateVariants(); err == nil {
		t.Fatal("variant accepted tool path")
	}
	e.Variants[0].Needs.Tools = []string{"git"}
	if err := e.validateVariants(); err != nil {
		t.Fatal(err)
	}
	m := machine("worker", "fake")
	m.CapabilityProfile.OS = e.Variants[0].Target.OS
	m.CapabilityProfile.Arch = e.Variants[0].Target.Arch
	m.ToolInventory = map[string][]string{"": {"git"}}
	s := spec("experiment")
	s.Extension = extensionKey(e)
	s.Needs.Tools = []string{"node", "git"}
	candidates := extensionJobs(&Job{Spec: s, Extensions: []Extension{e}}, &m, false)
	if len(candidates) != 1 || !slices.Equal(candidates[0].Spec.Needs.Tools, []string{"git", "node"}) {
		t.Fatalf("caller tools lost: %+v", candidates)
	}
	if toolsFit(candidates[0], &m) || !strings.Contains((*Queue)(nil).targetFitReason("tools", candidates[0], &m), "node") {
		t.Fatal("missing caller prerequisite admitted")
	}
	m.ToolInventory[""] = []string{"git", "node"}
	if !toolsFit(candidates[0], &m) {
		t.Fatal("union of present tools refused")
	}
	if !slices.Equal(e.Variants[0].Needs.Tools, []string{"git"}) {
		t.Fatal("mutated shared variant")
	}
}
