//go:build !windows

package cutover

import (
	"crypto/rand"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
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

// The cutover script's install rerun on a process-mode fixture: the queue
// and a worker on one host, a worker on the other. The first install
// installs the queue and the first worker, and the second host's worker
// install fails once. The runbook says to fix the cause and rerun install:
// the rerun must skip the roles already running the staged v7 build, leave
// them running, and install the worker that failed.
func TestInstallRerunFinishesAPartialInstall(t *testing.T) {
	for _, tool := range []string{"bash", "python3", "pgrep", "pkill", "cmp"} {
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
	service := "queue|join) trap 'exit 0' TERM; while :; do sleep 0.1; done ;;\n"
	// The staged v7 installer, as the real one behaves in process mode: it
	// writes itself at the role's binary path, then a v7 config. A host
	// with fail-once in its home fails its first install.
	installer := "#!/bin/sh\nM=$HOME/.local/share/mycelium\ncase $1 in\n" + service +
		"install) if [ -e \"$HOME/fail-once\" ]; then rm \"$HOME/fail-once\"; echo \"$2 install failed\" >&2; exit 1; fi\n" +
		"\tcp \"$0\" \"$M/$2/myce.new\" && mv \"$M/$2/myce.new\" \"$M/$2/myce\"\n" +
		"\tprintf '{\"role\":\"%s\"}' \"$2\" > \"$M/$2/config.json\" ;;\nesac\n"
	roles := map[string][]string{"a": {"queue", "worker"}, "b": {"worker"}}
	for h, rs := range roles {
		write(filepath.Join(home(h), ".local/share/mycelium/.v7-cutover/myce"), installer, 0o700)
		for _, r := range rs {
			d := dir(h, r)
			write(d+"/config.json", fmt.Sprintf(`{"state_dir":"state","role":%q,"host_id":"host-%s"}`, r, h), 0o600)
			write(d+"/myce", "#!/bin/sh\n# r6.77\ncase $1 in\n"+service+"esac\n", 0o700)
			cmd := map[string]string{"queue": "queue", "worker": "join"}[r]
			write(d+"/run.sh", fmt.Sprintf("exec %q %s --config %q\n", d+"/myce", cmd, d+"/config.json"), 0o600)
			sh := `(cd "$1" && exec sh ./run.sh) </dev/null >>"$1/service.log" 2>&1 &`
			if out, err := exec.Command("sh", "-c", sh, "sh", d).CombinedOutput(); err != nil {
				t.Fatalf("start %s %s: %v %s", h, r, err, out)
			}
		}
	}
	write(home("b")+"/fail-once", "", 0o600)
	pid := func(h, r string) string {
		out, _ := exec.Command("pgrep", "-f", dir(h, r)+"/myce (queue|join)").Output()
		return strings.TrimSpace(string(out))
	}
	isV7 := func(h, r string) bool {
		data, _ := os.ReadFile(dir(h, r) + "/config.json")
		return !strings.Contains(string(data), "state_dir")
	}
	for h, rs := range roles {
		for _, r := range rs {
			for i := 0; pid(h, r) == ""; i++ {
				if i > 100 {
					t.Fatalf("fixture %s %s did not start", h, r)
				}
				exec.Command("sleep", "0.05").Run()
			}
		}
	}
	config := filepath.Join(root, "config.sh")
	write(config, fmt.Sprintf("WORK=%q\nR677_REF=r6.77\nQUEUE=a\nHOSTS=\"a b\"\nSH_a=\"env HOME='%s'\"\nROLES_a=\"queue worker\"\nSVC_a=process\nSH_b=\"env HOME='%s'\"\nROLES_b=\"worker\"\nSVC_b=process\n",
		filepath.Join(root, "work"), home("a"), home("b")), 0o600)
	run := func(phase string) (string, error) {
		out, err := exec.Command("bash", script, config, phase).CombinedOutput()
		return string(out), err
	}
	if out, err := run("stop"); err != nil {
		t.Fatalf("stop: %v\n%s", err, out)
	}

	out, err := run("install")
	if err == nil || !strings.Contains(out, "worker install failed") {
		t.Fatalf("the first install passed or failed elsewhere: %v\n%s", err, out)
	}
	if !isV7("a", "queue") || !isV7("a", "worker") || isV7("b", "worker") || pid("a", "queue") == "" || pid("b", "worker") != "" {
		t.Fatalf("after the partial install: queue v7 %v, worker a v7 %v, worker b v7 %v\n%s", isV7("a", "queue"), isV7("a", "worker"), isV7("b", "worker"), out)
	}
	queuePID := pid("a", "queue")

	out, err = run("install")
	if err != nil {
		t.Fatalf("the install rerun stopped: %v\n%s", err, out)
	}
	for _, want := range []string{"queue: already runs the staged v7 install", "worker: already runs the staged v7 install", "installed v7 worker on b"} {
		if !strings.Contains(out, want) {
			t.Fatalf("install rerun output lacks %q:\n%s", want, out)
		}
	}
	for h, rs := range roles {
		for _, r := range rs {
			if !isV7(h, r) || pid(h, r) == "" {
				t.Fatalf("%s %s after the rerun: v7 %v, running %v\n%s", h, r, isV7(h, r), pid(h, r) != "", out)
			}
		}
	}
	if pid("a", "queue") != queuePID {
		t.Fatal("the rerun restarted the queue it had already installed")
	}
	// A third run is a no-op.
	if out, err := run("install"); err != nil || strings.Count(out, "already runs the staged v7 install") != 3 {
		t.Fatalf("a repeated install: %v\n%s", err, out)
	}
}

// remoteLib is the script's REMOTE_LIB text: the shell functions every phase
// runs on a host.
func remoteLib(t *testing.T) string { return scriptLib(t, "REMOTE_LIB") }

// scriptLib is one of the script's shell libraries (REMOTE_LIB, EXPORT_LIB).
func scriptLib(t *testing.T, name string) string {
	t.Helper()
	data, err := os.ReadFile("../../scripts/v7-cutover.sh")
	if err != nil {
		t.Fatal(err)
	}
	_, rest, ok := strings.Cut(string(data), "read -r -d '' "+name+" <<'LIB' || true\n")
	lib, _, ok2 := strings.Cut(rest, "\nLIB\n")
	if !ok || !ok2 {
		t.Fatal("the script has no " + name)
	}
	return lib
}

// A unit manager keeps a job loaded after its process exits. Rollback marks
// a role restored when svc_active passes, so svc_active must see a live
// process: launchd's running state with a PID, systemd's running main PID.
func TestServiceActiveNeedsALiveProcess(t *testing.T) {
	for _, tool := range []string{"sh", "awk"} {
		if _, err := exec.LookPath(tool); err != nil {
			t.Skipf("%s is not installed", tool)
		}
	}
	lib := remoteLib(t)
	for _, c := range []struct {
		kind, tool, out string
		live            bool
	}{
		{"launchd", "launchctl", "gui/501/local.mycelium.worker = {\n\tactive count = 0\n\ttype = LaunchAgent\n\tstate = not running\n\n\tprogram = /x/myce\n\tlast exit code = 1\n}\n", false},
		{"launchd", "launchctl", "gui/501/local.mycelium.worker = {\n\tactive count = 1\n\tstate = running\n\n\tpid = 4242\n\tendpoints = {\n\t\tstate = idle\n\t}\n}\n", true},
		{"launchd", "launchctl", "gui/501/local.mycelium.worker = {\n\tstate = spawn scheduled\n\tpid = 0\n}\n", false},
		{"systemd", "systemctl", "ActiveState=active\nSubState=exited\nMainPID=0\n", false},
		{"systemd", "systemctl", "ActiveState=activating\nSubState=auto-restart\nMainPID=0\n", false},
		{"systemd", "systemctl", "MainPID=4242\nActiveState=active\nSubState=running\n", true},
	} {
		home, bin := t.TempDir(), t.TempDir()
		fake := fmt.Sprintf("#!/bin/sh\ncat <<'OUT'\n%sOUT\n", c.out)
		if err := os.WriteFile(filepath.Join(bin, c.tool), []byte(fake), 0o700); err != nil {
			t.Fatal(err)
		}
		cmd := exec.Command("sh", "-c", "SVC="+c.kind+"\n"+lib+"\nsvc_active worker")
		cmd.Env = append(os.Environ(), "HOME="+home, "PATH="+bin+string(os.PathListSeparator)+os.Getenv("PATH"))
		out, err := cmd.CombinedOutput()
		if live := err == nil; live != c.live {
			t.Errorf("%s with\n%s\nlive %v, want %v (%v %s)", c.kind, c.out, live, c.live, err, out)
		}
	}
}

// Verify's job check runs after placement reopens. A carried queued job may
// run and fail, or be cancelled, before verify reads it: it is present under
// its ID, so verify accepts it. Only a job v7 lacks fails the check.
func TestVerifyAcceptsEveryStateACarriedJobCanReach(t *testing.T) {
	if _, err := exec.LookPath("python3"); err != nil {
		t.Skip("python3 is not installed")
	}
	data, err := os.ReadFile("../../scripts/v7-cutover.sh")
	if err != nil {
		t.Fatal(err)
	}
	_, rest, ok := strings.Cut(string(data), "python3 - \"$S/cutover-expected-jobs.txt\" <<PY\n")
	check, _, ok2 := strings.Cut(rest, "\nPY'")
	if !ok || !ok2 {
		t.Fatal("the script has no verify job check")
	}
	home := t.TempDir()
	q := filepath.Join(home, ".local/share/mycelium/queue")
	if err := os.MkdirAll(q, 0o700); err != nil {
		t.Fatal(err)
	}
	// The v7 CLI's status answer for each carried job; "gone" is unknown.
	cli := `#!/bin/sh
case $2 in
gone) echo '{"error":"job_unknown"}'; exit 1 ;;
*) printf '{"job":{"id":"%s","state":"%s"}}\n' "$2" "${2%%-*}" ;;
esac
`
	if err := os.WriteFile(filepath.Join(q, "myce"), []byte(cli), 0o700); err != nil {
		t.Fatal(err)
	}
	expected := filepath.Join(home, "expected.txt")
	run := func(rows string) (string, error) {
		if err := os.WriteFile(expected, []byte(rows), 0o600); err != nil {
			t.Fatal(err)
		}
		cmd := exec.Command("python3", "-", expected)
		cmd.Stdin = strings.NewReader(check)
		cmd.Env = append(os.Environ(), "HOME="+home)
		out, err := cmd.CombinedOutput()
		return string(out), err
	}
	reached := "failed-1 queued\ncancelled-2 queued\nsucceeded-3 running\nrunning-4 queued\nqueued-5 paused\npaused-6 queued\nstopping-7 stopping\n"
	if out, err := run(reached); err != nil {
		t.Fatalf("verify refused states carried jobs reach: %v\n%s", err, out)
	}
	if out, err := run(reached + "gone queued\n"); err == nil || !strings.Contains(out, "gone r6.77=queued v7=None MISSING") {
		t.Fatalf("verify passed a missing job: %v\n%s", err, out)
	}
}

// Rollback restarts each role the way r6.77's installer started it. A
// personal worker's launch agent keeps only KeepAlive.Crashed and never
// starts on bootstrap, so r6.77's installer kickstarts it; the dedicated
// lifetime (RunAtLoad) starts on bootstrap. Both must reach a live process.
// It runs disposable agents under their own labels in this user's launchd
// domain, never the real ones, and only on a Mac with a GUI session.
func TestRollbackStartsLegacyLaunchAgents(t *testing.T) {
	if runtime.GOOS != "darwin" || exec.Command("launchctl", "print", fmt.Sprintf("gui/%d", os.Getuid())).Run() != nil {
		t.Skip("needs a macOS GUI launchd domain")
	}
	lib := remoteLib(t)
	home := t.TempDir()
	for _, c := range []struct{ name, life string }{
		{"personal", "<key>KeepAlive</key><dict><key>Crashed</key><true/></dict>"},
		{"dedicated", "<key>RunAtLoad</key><true/><key>KeepAlive</key><dict><key>SuccessfulExit</key><false/></dict>"},
	} {
		t.Run(c.name, func(t *testing.T) {
			var b [4]byte
			rand.Read(b[:])
			role := fmt.Sprintf("v7-cutover-test-%s-%x", c.name, b)
			label := "local.mycelium." + role
			target := fmt.Sprintf("gui/%d/%s", os.Getuid(), label)
			t.Cleanup(func() { exec.Command("launchctl", "bootout", target).Run() })
			plist := filepath.Join(home, "Library/LaunchAgents", label+".plist")
			os.MkdirAll(filepath.Dir(plist), 0o700)
			body := `<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0"><dict><key>Label</key><string>` + label + `</string><key>ProgramArguments</key><array><string>/bin/sleep</string><string>600</string></array>` + c.life + `</dict></plist>
`
			if err := os.WriteFile(plist, []byte(body), 0o600); err != nil {
				t.Fatal(err)
			}
			cmd := exec.Command("sh", "-c", "SVC=launchd\n"+lib+"\nsvc_start "+role+" && svc_up "+role)
			cmd.Env = append(os.Environ(), "HOME="+home)
			if out, err := cmd.CombinedOutput(); err != nil {
				t.Fatalf("the %s agent did not start: %v %s", c.name, err, out)
			}
		})
	}
}
