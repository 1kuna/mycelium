//go:build darwin || linux

package runtime

import (
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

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
				if exit := waitExitOf(t, start(t, runner, s), 5*time.Second); exit.Code != 0 {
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
				for deadline := time.Now().Add(10 * time.Second); !strings.Contains(logs.String(), "inside=/myce-job-libs"); time.Sleep(20 * time.Millisecond) {
					if time.Now().After(deadline) {
						t.Fatalf("the job never ran inside its confinement; log %q", logs.String())
					}
				}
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
				waitExitOf(t, proc, 10*time.Second)
			})
		}
	}
}
