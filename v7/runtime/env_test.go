//go:build darwin || linux

package runtime

import (
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"mycelium/v7/contract"
	"mycelium/v7/env"
)

func TestSuppliedGoToolchainSurvivesOtherJobs(t *testing.T) {
	runners := enforcers(t)
	if len(runners) == 0 {
		t.Skip("no sandbox tool on this host")
	}
	for name, native := range runners {
		t.Run(name, func(t *testing.T) {
			cache := filepath.Join(t.TempDir(), "environments")
			parents := env.EnvironmentEntryParents(cache)
			native.(*Runner).cfg.EnvironmentCache = cache
			native.(*Runner).cfg.EnvironmentEntryParents = parents
			native.(*Runner).cfg.PublicImages = env.PublicImageRoot(cache)
			if err := os.MkdirAll(env.PublicImageRoot(cache), 0700); err != nil {
				t.Fatal(err)
			}
			goRoot := filepath.Join(parents[0], "tools", ".pixi", "envs", "default")
			goTool := filepath.Join(goRoot, "bin", "go")
			if err := os.MkdirAll(filepath.Dir(goTool), 0700); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(goTool, []byte("#!/bin/sh\necho original\n"), 0700); err != nil {
				t.Fatal(err)
			}
			download := filepath.Join(cache, "downloads", "pixi", "go")
			if err := os.MkdirAll(filepath.Dir(download), 0700); err != nil {
				t.Fatal(err)
			}
			if err := os.Link(goTool, download); err != nil {
				t.Fatal(err)
			}
			writer := spec(t, `
set -eu
# This job has no activated environment and lives through another install.
touch ready
while [ ! -f proceed ]; do sleep 0.05; done
export LC_ALL=C
denied() {
    if "$@" 2> error; then exit 2; fi
    grep -E 'Permission denied|Operation not permitted|Read-only file system' error
}
test -z "${GOROOT:-}"
test -f "$TOOL"
test -f "$NEW"
denied sh -c 'printf "#!/bin/sh\necho changed\n" > "$1"' sh "$TOOL"
denied touch "${TOOL%/*}/new"
denied mv "$TOOL" "$TOOL.moved"
denied rm "$TOOL"
denied sh -c ': > "$1"' sh "$NEW"
denied sh -c ': > "$1"' sh "$DOWNLOAD"
`)
			var writerLogs logBuf
			writer.PlainPayload, writer.Logs, writer.Env["TOOL"] = true, &writerLogs, goTool
			install := filepath.Join(parents[0], "other")
			writer.Env["NEW"] = filepath.Join(install, "go")
			writer.Env["DOWNLOAD"] = download
			running := start(t, native, writer)
			waitFor(t, "the ordinary job to start", func() bool {
				_, err := os.Stat(filepath.Join(writer.Dirs.Work, "ready"))
				return err == nil
			})
			if err := os.Mkdir(install, 0700); err != nil {
				t.Fatal(err)
			}
			installer := specIn(t, install, `printf installed > ../go`)
			if exit := waitExitOf(t, start(t, native, installer)); exit.Code != 0 {
				t.Fatalf("installer: %+v", exit)
			}
			idle := filepath.Join(parents[0], "idle")
			if err := os.Mkdir(idle, 0700); err != nil {
				t.Fatal(err)
			}
			if err := env.New(cache, nil, native).Remove(t.Context(), "idle"); err != nil {
				t.Fatal(err)
			}
			if _, err := os.Stat(idle); !os.IsNotExist(err) {
				t.Fatalf("idle environment survived eviction: %v", err)
			}
			if err := os.WriteFile(filepath.Join(writer.Dirs.Work, "proceed"), nil, 0600); err != nil {
				t.Fatal(err)
			}
			if exit := waitExitOf(t, running); exit.Code != 0 {
				t.Fatalf("ordinary writer: %+v\n%s", exit, writerLogs.String())
			}
			reader := spec(t, `test "$(go)" = original && echo result > output && echo scratch > "$TMPDIR/probe"`)
			var readerLogs logBuf
			reader.PlainPayload, reader.Logs, reader.Env["GOROOT"] = true, &readerLogs, goRoot
			reader.Env["PATH"] = filepath.Dir(goTool) + ":" + reader.Env["PATH"]
			reader.ReadRoots = []string{goRoot}
			reader.Env[contract.EnvEnvironmentDir] = filepath.Join(parents[0], "tools")
			if exit := waitExitOf(t, start(t, native, reader)); exit.Code != 0 {
				t.Fatalf("next job failed: %+v\nwriter: %s\nreader: %s", exit, writerLogs.String(), readerLogs.String())
			}
		})
	}
}

func TestLinkedEnvironmentCacheIsReadOnly(t *testing.T) {
	for name, runner := range enforcers(t) {
		if name == "landlock" {
			continue // plain read-only caches require a mount or Seatbelt
		}
		for _, isolation := range []string{"sandboxed", "unsandboxed"} {
			t.Run(name+"/"+isolation, func(t *testing.T) {
				s := spec(t, `
set -eu
test "$(cat node_modules/package)" = locked
if (printf tampered > node_modules/package) ||
   (printf tampered > "$CACHE/node_modules/package"); then
  exit 2
fi
test "$(cat node_modules/package)" = locked
`)
				cache := t.TempDir()
				modules := filepath.Join(cache, "node_modules")
				for _, dir := range []string{modules, s.Dirs.Work} {
					if err := os.MkdirAll(dir, 0o700); err != nil {
						t.Fatal(err)
					}
				}
				if err := os.Symlink(modules, filepath.Join(s.Dirs.Work, "node_modules")); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(filepath.Join(modules, "package"), []byte("locked"), 0o600); err != nil {
					t.Fatal(err)
				}
				var logs logBuf
				s.Isolation, s.Logs, s.Env["CACHE"] = isolation, &logs, cache
				s.ReadOnly, s.ReadRoots = []string{cache}, []string{cache}
				if exit := waitExitOf(t, start(t, runner, s)); exit.Code != 0 {
					t.Fatalf("linked environment was not readable and immutable: %+v\n%s", exit, logs.String())
				}
			})
		}
	}
}

// A job's loader and runtime settings act only inside its confinement.
// The supervisor, the confiner and the launcher run with none of the job's
// environment, and the job's own processes get exactly theirs. Seen in
// review: bubblewrap's loader read a job's LD_PRELOAD before bubblewrap
// applied the credential masks.
func TestJobEnvironmentReachesOnlyTheConfinement(t *testing.T) {
	rs := enforcers(t)
	if len(rs) == 0 {
		t.Skip("no sandbox tool on this host (bubblewrap, Landlock or Seatbelt)")
	}
	loader := map[string]string{
		"LD_PRELOAD":            "/myce-job-libs/preload.so",
		"LD_LIBRARY_PATH":       "/myce-job-libs",
		"DYLD_INSERT_LIBRARIES": "/myce-job-libs/preload.dylib",
		"GODEBUG":               "inittrace=1",
	}
	for name, r := range rs {
		for _, isolation := range []string{"sandboxed", "unsandboxed"} {
			t.Run(name+"/"+isolation, func(t *testing.T) {
				s := spec(t, `echo "inside=$LD_LIBRARY_PATH"; while :; do sleep 0.05; done`)
				for k, v := range loader {
					s.Env[k] = v
				}
				var logs logBuf
				s.Isolation, s.Logs = isolation, &logs
				proc := start(t, r, s).(*process)
				// A runtime process that took the job's loader settings may never
				// start the job at all (dyld refuses a missing insert library).
				waitFor(t, "the job to run inside its confinement", func() bool {
					select {
					case <-proc.gone:
						t.Fatalf("the job exited first; log %q", logs.String())
					default:
					}
					return strings.Contains(logs.String(), "inside=/myce-job-libs")
				})
				pids, err := proc.g.members()
				if err != nil {
					t.Fatal(err)
				}
				checked := 0
				for _, pid := range pids {
					argv, env, err := procEnv(pid)
					if err != nil || len(argv) == 0 {
						continue // a short-lived sleep that already exited
					}
					if job := filepath.Base(argv[0]); job == "sh" || job == "sleep" {
						continue // the job's own processes: its environment is theirs
					}
					checked++
					for k := range loader {
						if slices.ContainsFunc(env, func(kv string) bool { return strings.HasPrefix(kv, k+"=") }) {
							t.Errorf("%v (pid %d) runs outside the job with its %s", argv, pid, k)
						}
					}
					if pid == proc.leader && len(env) != 0 {
						t.Errorf("supervisor environment %q, want none", env)
					}
				}
				if checked < 2 { // the supervisor and at least the launcher
					t.Fatalf("checked %d runtime processes of %v", checked, pids)
				}
				if strings.Contains(logs.String(), "init internal/") {
					t.Errorf("a runtime process ran with the job's GODEBUG: %q", logs.String())
				}
				if err := proc.Kill(); err != nil {
					t.Fatalf("stop confined job: %v", err)
				}
				waitExitOf(t, proc)
			})
		}
	}
}
