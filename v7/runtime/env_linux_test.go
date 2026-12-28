package runtime

import (
	"bytes"
	"os"
	"path/filepath"
	"strconv"
	"testing"

	"mycelium/v7/contract"
	"mycelium/v7/env"
)

// enforcers is every Linux confiner this host can run, each forced.
func enforcers(*testing.T) map[string]contract.Runner {
	exe, _ := os.Executable()
	out := map[string]contract.Runner{}
	if m := sandboxMode(); m.enforcer == "bwrap" {
		r := &Runner{cfg: Config{Slice: testSlice()}}
		r.once.Do(func() { r.exe, r.host = exe, linuxHost{enforcer: "bwrap", tool: m.tool} })
		out["bwrap"] = r
	}
	if landlockABI() >= landlockCacheABI {
		r := &Runner{cfg: Config{}}
		r.once.Do(func() { r.exe, r.host = exe, linuxHost{enforcer: "landlock"} })
		out["landlock"] = r
	}
	return out
}

func TestSandboxedEnvironmentPython(t *testing.T) {
	runners := enforcers(t)
	if len(runners) == 0 {
		t.Skip("no Linux sandbox available")
	}
	state := t.TempDir()
	cache := filepath.Join(state, "cache", "environments")
	parents := env.EnvironmentEntryParents(cache)
	install := filepath.Join(cache, "python", "selected")
	input := filepath.Join(state, "cache", "inputs", "trees", "selected")
	credential := filepath.Join(input, "credential")
	hidden := filepath.Join(state, "private")
	hiddenFile := filepath.Join(hidden, "data")
	otherPython := filepath.Join(cache, "python", "other", "data")
	denied := []string{credential, hiddenFile, filepath.Join(filepath.Dir(input), "other", "data"),
		otherPython, filepath.Join(parents[0], "other", "data"), filepath.Join(state, "attempts", "other", "data")}
	for _, path := range append(denied, filepath.Join(input, "data")) {
		if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte("fixture"), 0600); err != nil {
			t.Fatal(err)
		}
	}
	// An input with a venv-shaped link cannot select a second installation.
	fakeBin := filepath.Join(input, "venv", "bin")
	if err := os.MkdirAll(fakeBin, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(otherPython, filepath.Join(fakeBin, "python")); err != nil {
		t.Fatal(err)
	}

	// Exercise a real interpreter through each layout. The Linux gate
	// already runs in the project's frozen Pixi environment.
	python, err := os.ReadFile("/usr/bin/python3")
	if err != nil {
		t.Fatal(err)
	}
	venv := filepath.Join(parents[0], "uv", "venv")
	writePython := func(prefix string) {
		t.Helper()
		if err := os.MkdirAll(filepath.Join(prefix, "bin"), 0700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(prefix, "bin", "python3"), python, 0700); err != nil {
			t.Fatal(err)
		}
	}
	writePython(install)
	if err := os.MkdirAll(filepath.Join(venv, "bin"), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(filepath.Join(install, "bin", "python3"), filepath.Join(venv, "bin", "python")); err != nil {
		t.Fatal(err)
	}
	pixiEntry, pixi := os.Getenv(contract.EnvEnvironmentDir), os.Getenv("CONDA_PREFIX")
	// A job given only Go has a Pixi environment without Python.
	if _, err := os.Stat(filepath.Join(pixi, "bin", "python")); err == nil && pixiEntry != "" && pixi == filepath.Join(pixiEntry, ".pixi", "envs", "default") {
		t.Log("using the active Pixi environment")
	} else {
		pixiEntry = filepath.Join(parents[0], "pixi")
		pixi = filepath.Join(pixiEntry, ".pixi", "envs", "default")
		writePython(pixi)
		if err := os.Symlink("python3", filepath.Join(pixi, "bin", "python")); err != nil {
			t.Fatal(err)
		}
	}
	for name, runner := range runners {
		runner.(*Runner).cfg = Config{StateRoot: state, Credentials: []string{credential, hidden},
			EnvironmentCache: cache, EnvironmentEntryParents: parents}
		for _, tc := range []struct{ kind, entry, prefix, variable string }{
			{"uv", filepath.Dir(venv), venv, "VIRTUAL_ENV"},
			{"pixi", pixiEntry, pixi, "CONDA_PREFIX"},
		} {
			t.Run(name+"/"+tc.kind, func(t *testing.T) {
				s := spec(t, `
set -eu
python -B -c 'import os, sys
prefix = os.environ.get("VIRTUAL_ENV") or os.environ["CONDA_PREFIX"]
assert sys.executable == prefix + "/bin/python", sys.executable
with open(os.environ["MYCE_INPUT_DATA"] + "/data") as f:
    assert f.read() == "fixture"'
for path in "$@"; do
    test -z "$(cat "$path" 2>/dev/null || true)"
done
if (echo changed > "$MYCE_INPUT_DATA/data"); then exit 2; fi
`)
				var logs logBuf
				s.Command = append(append(s.Command, "myce-result"), denied...)
				s.Isolation, s.Logs = "sandboxed", &logs
				s.Env[tc.variable] = tc.prefix
				s.Env["PATH"] = filepath.Join(tc.prefix, "bin") + ":" + s.Env["PATH"]
				s.Env["MYCE_INPUT_DATA"] = input
				s.ReadRoots, s.InputPaths = []string{tc.entry}, []string{input, hiddenFile}
				if exit := waitExitOf(t, start(t, runner, s)); exit.Code != 0 || exit.Signaled {
					t.Fatalf("sandboxed python: %+v\n%s", exit, logs.String())
				}
			})
		}
	}
}

func procEnv(pid int) (argv, env []string, err error) {
	dir := "/proc/" + strconv.Itoa(pid)
	cmdline, err := os.ReadFile(dir + "/cmdline")
	if err != nil {
		return nil, nil, err
	}
	environ, err := os.ReadFile(dir + "/environ")
	if err != nil {
		return nil, nil, err
	}
	split := func(b []byte) []string {
		var out []string
		for _, f := range bytes.Split(bytes.TrimRight(b, "\x00"), []byte{0}) {
			if len(f) > 0 {
				out = append(out, string(f))
			}
		}
		return out
	}
	return split(cmdline), split(environ), nil
}
