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

func TestPortableRequirementsResolveOrKeepOriginal(t *testing.T) {
	const raw = "pytest==8.4.2\n"
	const pins = "colorama==0.4.6 ; sys_platform == 'win32'\n" + raw
	dir, _ := checkout(t, map[string]string{"requirements.txt": raw, "payload.bin": strings.Repeat("x", 5<<20)})
	t.Chdir(dir)
	bin := t.TempDir()
	t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))
	t.Setenv("MYCE_TOKEN", "fixture-secret")
	uv := filepath.Join(bin, "uv")
	writeResolver := func(body string) {
		t.Helper()
		if err := os.WriteFile(uv, []byte("#!/bin/sh\nset -eu\n"+body), 0700); err != nil {
			t.Fatal(err)
		}
	}
	submit := func(key string) (contract.Submission, []string) {
		t.Helper()
		d := &Discovery{}
		sub, done, err := Portable(t.Context(), PortableOptions{Command: []string{"python3.12", "-m", "pytest"}, Discovery: d}, contract.Overrides{Key: key})
		if err != nil {
			t.Fatal(err)
		}
		defer done()
		return sub, d.Notes
	}
	writeResolver("test -z \"${MYCE_TOKEN-}\"\ntest \"$(cat)\" = 'pytest==8.4.2'\ncat <<'PINS'\n" + pins + "PINS\n")
	first, _ := submit("")
	if _, ok := first.Spec.Files[contract.FirstSourcePart]; !ok {
		t.Fatal("fixture did not produce multipart source")
	}
	if got := first.Spec.Environment.Files["requirements.txt"]; string(got) != pins {
		t.Fatalf("resolved lock = %q", got)
	}
	if err := RecordJob(first.Receipt, contract.Job{ID: "fixture", State: contract.JobState("succeeded")}); err != nil {
		t.Fatal(err)
	}
	writeResolver("exit 1\n")
	repeat, _ := submit("")
	if contract.SubmissionFingerprint(first.Spec) != contract.SubmissionFingerprint(repeat.Spec) {
		t.Error("repeat discarded its resolved requirements")
	}
	fallback, notes := submit("fallback")
	if got := fallback.Spec.Environment.Files["requirements.txt"]; string(got) != raw ||
		!slices.Contains(notes, "Could not resolve requirements.txt on this computer. Sending the original requirements.") {
		t.Fatalf("fallback lock = %q, notes = %q", got, notes)
	}
	t.Run("installer options", func(t *testing.T) {
		const input = "--only-binary :all:\n" + raw
		if err := os.WriteFile("requirements.txt", []byte(input), 0600); err != nil {
			t.Fatal(err)
		}
		writeResolver("cat <<'PINS'\n" + pins + "PINS\n")
		sub, _ := submit("binary")
		if string(sub.Spec.Environment.Files["requirements.txt"]) != input {
			t.Fatal("resolution discarded installer options")
		}
	})
	t.Run("private index environment", func(t *testing.T) {
		if err := os.WriteFile("requirements.txt", []byte(raw), 0600); err != nil {
			t.Fatal(err)
		}
		t.Setenv("UV_INDEX_URL", "https://index.example.invalid/fixture-private-token/simple")
		writeResolver("printf '%s\\n' \"--index-url ${UV_INDEX_URL:-unset}\" 'pytest==8.4.2'\n")
		sub, _ := submit("private")
		if string(sub.Spec.Environment.Files["requirements.txt"]) != raw {
			t.Fatal("resolution rewrote requirements with a private index configured")
		}
	})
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
	const pin = "packaging==24.2\n"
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
		if err == nil || !strings.Contains(err.Error(), `uv pip compile "requirements.txt" -o requirements.lock`) {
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
