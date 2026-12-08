//go:build !windows

package cutover

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

// The cutover script's rollback on a process-mode fixture (the rehearsal
// service kind): two hosts, the queue and a worker on one and a worker on
// the other, all stopped by the stop phase. The install reached only the
// queue, and the second host's worker fails to start on the first rollback.
// Rollback must restart every role the stop phase halted, and keep the
// failed role's record so running rollback again restarts it.
func TestRollbackRestartsEveryRoleTheCutoverStopped(t *testing.T) {
	for _, tool := range []string{"bash", "python3", "pgrep", "pkill"} {
		if _, err := exec.LookPath(tool); err != nil {
			t.Skipf("%s is not installed", tool)
		}
	}
	t.Parallel()
	root := t.TempDir()
	t.Cleanup(func() { exec.Command("pkill", "-KILL", "-f", root).Run() })
	script, _ := filepath.Abs("../../scripts/v7-cutover.sh")
	home := func(h string) string { return filepath.Join(root, h) }
	dir := func(h, r string) string { return filepath.Join(home(h), ".local/share/mycelium", r) }
	write := func(path, data string, mode os.FileMode) {
		t.Helper()
		if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(data), mode); err != nil {
			t.Fatal(err)
		}
	}
	// A role install: config, a service that runs until SIGTERM and answers
	// the queue CLI calls rollback makes, and the process-mode run.sh.
	install := func(h, r, release string) {
		d := dir(h, r)
		write(d+"/config.json", fmt.Sprintf(`{"release":%q,"state_dir":"state","role":%q,"host_id":"host-%s"}`, release, r, h), 0o600)
		write(d+"/myce", "#!/bin/sh\n# "+release+"\ncase $1 in\nqueue|join|service) trap 'exit 0' TERM; while :; do sleep 0.1; done ;;\nstatus) echo '{}' ;;\nesac\n", 0o700)
		cmd := map[string]string{"queue": "queue", "worker": "join"}[r]
		write(d+"/run.sh", fmt.Sprintf("exec %q %s --config %q\n", d+"/myce", cmd, d+"/config.json"), 0o600)
	}
	start := func(h, r string) {
		t.Helper()
		sh := `(cd "$1" && exec sh ./run.sh) </dev/null >>"$1/service.log" 2>&1 &`
		if out, err := exec.Command("sh", "-c", sh, "sh", dir(h, r)).CombinedOutput(); err != nil {
			t.Fatalf("start %s %s: %v %s", h, r, err, out)
		}
	}
	running := func(h, r string) bool {
		return exec.Command("pgrep", "-f", dir(h, r)+"/myce (queue|join)").Run() == nil
	}
	roles := map[string][]string{"a": {"queue", "worker"}, "b": {"worker"}}
	for h, rs := range roles {
		for _, r := range rs {
			install(h, r, "r6.77")
			start(h, r)
		}
	}
	config := filepath.Join(root, "config.sh")
	write(config, fmt.Sprintf(`WORK=%q
R677_REF=r6.77
QUEUE=a
HOSTS="a b"
SH_a="env HOME='%s'"
ROLES_a="queue worker"
SVC_a=process
SH_b="env HOME='%s'"
ROLES_b="worker"
SVC_b=process
`, filepath.Join(root, "work"), home("a"), home("b")), 0o600)
	run := func(phase string) (string, error) {
		out, err := exec.Command("bash", script, config, phase).CombinedOutput()
		return string(out), err
	}
	for h, rs := range roles {
		for _, r := range rs {
			for i := 0; !running(h, r); i++ {
				if i > 100 {
					t.Fatalf("fixture %s %s did not start", h, r)
				}
				exec.Command("sleep", "0.05").Run()
			}
		}
	}

	if out, err := run("stop"); err != nil {
		t.Fatalf("stop: %v\n%s", err, out)
	}
	for h, rs := range roles {
		for _, r := range rs {
			if running(h, r) {
				t.Fatalf("%s %s still runs after stop", h, r)
			}
		}
	}
	// The install phase reached only the queue: it kept r6.77's files and
	// replaced them with a running v7 queue and its state root.
	stage := filepath.Join(home("a"), ".local/share/mycelium/.v7-cutover/r6.77/queue")
	if err := os.MkdirAll(stage, 0o700); err != nil {
		t.Fatal(err)
	}
	for _, f := range []string{"config.json", "myce", "run.sh"} {
		if out, err := exec.Command("cp", "-p", dir("a", "queue")+"/"+f, stage+"/"+f).CombinedOutput(); err != nil {
			t.Fatalf("%v %s", err, out)
		}
	}
	write(stage+"/absent", "credentials.json\njoining.json\n", 0o600)
	write(stage+"/kept", "", 0o600)
	install("a", "queue", "v7")
	write(dir("a", "queue")+"/v7/queue.db", "v7", 0o600)
	start("a", "queue")
	// The second host's worker can't start: its run.sh is missing.
	runSh := dir("b", "worker") + "/run.sh"
	if err := os.Rename(runSh, runSh+".away"); err != nil {
		t.Fatal(err)
	}

	out, err := run("rollback")
	if err == nil {
		t.Fatalf("rollback passed with a worker that never started:\n%s", out)
	}
	for _, want := range []string{"rollback queue on a: restored r6.77 files and restarted", "rollback worker on a: restarted (v7 was never installed)"} {
		if !strings.Contains(out, want) {
			t.Fatalf("rollback output lacks %q:\n%s", want, out)
		}
	}
	if !running("a", "queue") || !running("a", "worker") || running("b", "worker") {
		t.Fatalf("after the first rollback: queue %v, worker a %v, worker b %v\n%s",
			running("a", "queue"), running("a", "worker"), running("b", "worker"), out)
	}
	if _, err := os.Stat(home("b") + "/.local/share/mycelium/.v7-cutover/r6.77/worker"); err != nil {
		t.Fatalf("the failed worker's rollback record is gone: %v", err)
	}

	if err := os.Rename(runSh+".away", runSh); err != nil {
		t.Fatal(err)
	}
	if out, err := run("rollback"); err != nil || !strings.Contains(out, "rollback worker on b: restarted (v7 was never installed)") ||
		!strings.Contains(out, "rollback queue on a: nothing owed") {
		t.Fatalf("second rollback: %v\n%s", err, out)
	}
	for h, rs := range roles {
		for _, r := range rs {
			if !running(h, r) {
				t.Fatalf("%s %s is not running after rollback", h, r)
			}
			if data, _ := os.ReadFile(dir(h, r) + "/config.json"); !strings.Contains(string(data), `"r6.77"`) {
				t.Fatalf("%s %s config after rollback: %s", h, r, data)
			}
		}
	}
	if data, _ := os.ReadFile(dir("a", "queue") + "/myce"); !strings.Contains(string(data), "r6.77") {
		t.Fatal("the queue runs v7's binary after rollback")
	}
	if kept, _ := filepath.Glob(dir("a", "queue") + "/v7.rolledback-*/queue.db"); len(kept) != 1 {
		t.Fatal("v7's queue state was not kept aside")
	}
}
