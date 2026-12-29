package author

import (
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"mycelium/v7/contract"
	"mycelium/v7/env"
)

func requirementsTestTool(t *testing.T, name, script string) string {
	t.Helper()
	bin := t.TempDir()
	file := filepath.Join(bin, name)
	if err := os.WriteFile(file, []byte("#!/bin/sh\nset -eu\n"+script), 0755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))
	return file
}

func TestPortableRequirementsFreezeIncludesAndReuseAcceptedPins(t *testing.T) {
	dir, _ := checkout(t, map[string]string{
		"requirements.txt": "-r deps/test.in\n-c constraints.txt\n",
		"deps/test.in":     "pytest[testing]>=8.4 ; sys_platform == 'linux'\n",
		"constraints.txt":  "pytest==8.4.2\n",
	})
	t.Chdir(dir)
	input, err := readRequirements(dir, "requirements.txt")
	if err != nil || !input.resolve() || len(input.files) != 3 {
		t.Fatalf("expected an ordinary requirements list with two includes, got %+v, %v", input, err)
	}
	requirementsTestTool(t, "python3", "echo 3.11\n")
	resolver := requirementsTestTool(t, "uv", `
case " $* " in
  *" pip compile --universal --python-version 3.11 "*) ;;
  *) exit 1 ;;
esac
case " $* " in
  *" --emit-build-options "*) exit 1 ;;
esac
test -z "${MYCE_TOKEN-}"
test -f deps/test.in
test -f constraints.txt
printf '%s\n' "pluggy==1.6.0 ; sys_platform == 'linux'" "pytest==8.4.2 ; sys_platform == 'linux'"
`)
	t.Setenv("MYCE_TOKEN", "fixture-private-token")
	cmd := PortableOptions{Command: []string{"python3", "-m", "pytest"}, Discovery: &Discovery{}}
	submit := func() (contract.Submission, func()) {
		t.Helper()
		sub, release, err := Portable(t.Context(), cmd, contract.Overrides{})
		if err != nil {
			t.Fatal(err)
		}
		return sub, release
	}
	first, release := submit()
	release()
	if err := RecordJob(first.Receipt, contract.Job{ID: "fixture", State: contract.JobState("succeeded")}); err != nil {
		t.Fatal(err)
	}
	lock := string(first.Spec.Environment.Files["requirements.txt"])
	if first.Spec.Environment.Python != "3.11" || !strings.Contains(lock, "pluggy==1.6.0") || !strings.Contains(lock, "sys_platform == 'linux'") {
		t.Fatalf("resolved environment = %+v", first.Spec.Environment)
	}
	if err := os.WriteFile(resolver, []byte("#!/bin/sh\nexit 1\n"), 0755); err != nil {
		t.Fatal(err)
	}
	repeat, release := submit()
	defer release()
	if first.Spec.SubmissionKey != repeat.Spec.SubmissionKey || contract.SubmissionFingerprint(first.Spec) != contract.SubmissionFingerprint(repeat.Spec) {
		t.Fatal("repeating accepted work changed its key or pins")
	}
}

func TestPortableRequirementsRejectCredentialsInInclude(t *testing.T) {
	dir, _ := checkout(t, map[string]string{
		"requirements.txt": "-r deps.in\n",
		"deps.in":          "--index-url https://user:fixture-secret@example.invalid/simple\npytest\n",
	})
	t.Chdir(dir)
	_, _, err := Portable(t.Context(), PortableOptions{Command: []string{"python3", "-m", "pytest"}}, contract.Overrides{})
	if err == nil || !strings.Contains(err.Error(), "remove embedded credentials") || strings.Contains(err.Error(), "fixture-secret") {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestPythonLockVersion(t *testing.T) {
	for _, tc := range []struct {
		name, lock, rule, locked, pin, want string
	}{
		{name: "default", lock: "requirements.txt", want: "3.12"},
		{name: "pin", lock: "requirements.txt", pin: "3.11.9", rule: ">=3.12", want: "3.11"},
		{name: "project", lock: "requirements.txt", rule: ">=3.10,<3.12", want: "3.10"},
		{name: "lock above default", lock: "uv.lock", locked: ">=3.13", want: "3.13"},
		{name: "lock below default", lock: "uv.lock", locked: ">=3.10,<3.12", want: "3.10"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			files := map[string]string{"run.py": "print(1)\n", tc.lock: ""}
			if tc.lock == "requirements.txt" {
				files[tc.lock] = "# no dependencies\n"
			}
			if tc.lock == "uv.lock" {
				files[tc.lock] = "requires-python = '" + tc.locked + "'\n"
				files["pyproject.toml"] = "[project]\nname = 'sample'\nversion = '0.0.0'\n"
			}
			if tc.rule != "" {
				files["pyproject.toml"] = "[project]\nrequires-python = '" + tc.rule + "'\n"
			}
			if tc.pin != "" {
				files[".python-version"] = tc.pin + "\n"
			}
			dir, _ := checkout(t, files)
			if tc.lock == "uv.lock" {
				e, err := detectLock(dir, tc.lock, "")
				if err != nil || e.Python != tc.want {
					t.Fatalf("environment = %+v, error = %v, want Python %s", e, err, tc.want)
				}
				return
			}
			t.Chdir(dir)
			d := &Discovery{}
			sub, release, err := Portable(t.Context(), PortableOptions{
				Command: []string{"python", "run.py"}, Discovery: d,
			}, contract.Overrides{})
			if err != nil {
				t.Fatal(err)
			}
			defer release()
			note := slices.ContainsFunc(d.Notes, func(s string) bool {
				return strings.Contains(s, "Using Python 3.12") && strings.Contains(s, ".python-version")
			})
			if got := sub.Spec.Environment.Python; got != tc.want || note != (tc.name == "default") {
				t.Fatalf("Python = %q, notes = %v, want Python %s", got, d.Notes, tc.want)
			}
		})
	}
}

func TestNamedPythonRequirements(t *testing.T) {
	pin := "packaging==24.2 --hash=sha256:" + strings.Repeat("a", 64) + "\n"
	requirementsTestTool(t, "uv", "exit 1\n")
	dir, _ := checkout(t, map[string]string{
		"run.py":                  "print(1)\n",
		"ci/requirements-dev.txt": pin,
		"requirements.lock":       pin,
	})
	t.Chdir(dir)
	for _, tc := range []struct {
		lock, want string
	}{
		{lock: "ci/requirements-dev.txt", want: "ci/requirements.txt"},
		{lock: "requirements.lock", want: "requirements.txt"},
	} {
		command := []string{"python", "run.py"}
		sub, release, err := Portable(t.Context(), PortableOptions{
			Command: command, Lock: tc.lock, Discovery: &Discovery{},
		}, contract.Overrides{})
		if err != nil {
			t.Fatal(err)
		}
		defer release()
		e := sub.Spec.Environment
		if e.LockFile != tc.want || len(e.Files) != 1 || string(e.Files["requirements.txt"]) != pin {
			t.Fatalf("recipe = %+v, want %s", e, tc.want)
		}
		if _, err := env.Variants(sub.Spec, nil); err != nil {
			t.Fatalf("existing environment recipe rejected: %v", err)
		}
	}
}

func TestSavedNamedPythonRequirements(t *testing.T) {
	dir, _ := checkout(t, map[string]string{
		"run.py":            "print(1)\n",
		"requirements.lock": "packaging==24.2\n",
		".python-version":   "3.12\n",
	})
	t.Chdir(dir)
	if err := Init(dir, InitOptions{Lock: "requirements.lock", Command: []string{"python", "run.py"}}); err != nil {
		t.Fatal(err)
	}
	sub, release, err := LockEntry(t.Context(), filepath.Join(dir, ".mycelium", "adapter.yaml"), "test", contract.Overrides{})
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	if e := sub.Spec.Environment; e.LockFile != "requirements.txt" || string(e.Files["requirements.txt"]) != "packaging==24.2\n" {
		t.Fatalf("recipe = %+v", e)
	}
}

func TestPythonRequirementsRejectUnrelatedAndIncludedFiles(t *testing.T) {
	dir := t.TempDir()
	for _, name := range []string{"Cargo.lock", "yarn.lock", "poetry.lock", "Gemfile.lock", "notes.txt"} {
		writeFiles(t, dir, map[string]string{name: "meeting notes\n", ".python-version": "3.12\n"})
		e, err := detectLock(dir, name, "")
		// yarn.lock belongs to Yarn and needs package.json.
		if err == nil {
			t.Errorf("%s accepted as %+v", name, e)
		}
	}
	for _, include := range []string{"-r base.txt", "-cbase.txt", "--requirement=base.txt", "--constraint base.txt", "-r\\\n base.txt"} {
		writeFiles(t, dir, map[string]string{"requirements.txt": include + "\n"})
		legacy := contract.EnvironmentRecipe{LockFile: "requirements.txt", Python: "3.12",
			Files: map[string][]byte{"requirements.txt": []byte(include + "\n")}}
		if findings := env.LockFindings(legacy); len(findings) == 0 {
			t.Errorf("the existing worker validator accepted include %q", include)
		}
		err := attachLock(&environment{LockFile: "requirements.txt"}, dir)
		if err == nil || !strings.Contains(err.Error(), "self-contained requirements") {
			t.Errorf("include %q: %v", include, err)
		}
	}
}

func TestNamedRequirementsArgumentDoesNotOverrideUVLock(t *testing.T) {
	dir, _ := checkout(t, map[string]string{
		"check.py":               "print(1)\n",
		"requirements-test.lock": "packaging==24.2\n",
		"pyproject.toml":         "[project]\nname = 'sample'\nversion = '0.0.0'\nrequires-python = '>=3.12'\n",
		"uv.lock":                "version = 1\nrequires-python = '>=3.12'\n",
		"pixi.toml":              "[workspace]\nchannels = ['conda-forge']\nplatforms = ['linux-64']\n[dependencies]\nuv = '*'\n",
		"pixi.lock":              "version: 6\nenvironments:\n  default:\n    channels: []\n    packages:\n      linux-64:\n      - conda: https://conda.anaconda.org/conda-forge/linux-64/uv-0.9.30-h6dd6661_0.conda\npackages: []\n",
	})
	t.Chdir(dir)
	command := strings.Fields("uv run --locked --project . --with-requirements requirements-test.lock python check.py")
	sub, _, err := Portable(t.Context(), PortableOptions{Command: command, Resolve: true, OS: "linux"}, contract.Overrides{})
	if err != nil {
		t.Fatal(err)
	}
	if sub.Spec.Environment.LockFile != "pixi.lock" || !slices.Equal(sub.Spec.Run.Command, command) {
		t.Fatalf("uv should run its own locked project with the extra requirements: %+v %v", sub.Spec.Environment, sub.Spec.Run.Command)
	}
}

func TestNoGitInputHintInLinkedWorktree(t *testing.T) {
	_, git := checkout(t, map[string]string{"run.sh": "#!/bin/sh\ntest -f '.git'\n"})
	dir := t.TempDir()
	git("worktree", "add", "--detach", dir, "HEAD")
	tree, _, err := worktree(t.Context(), dir, source{}, false)
	if err != nil {
		t.Fatal(err)
	}
	named, err := nameFiles(t.Context(), dir, tree, [][]string{{"sh", "run.sh"}}, nil, nil, nil, false, "", "")
	if err != nil {
		t.Fatal(err)
	}
	for _, note := range named.notes {
		if strings.Contains(note, "--input .git") {
			t.Fatalf("suggested shipping Git metadata: %s", note)
		}
	}
}
