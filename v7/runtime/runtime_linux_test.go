package runtime

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"mycelium/v7/contract"
)

func TestLaunchRequiresKernelIsolation(t *testing.T) {
	r := &Runner{}
	r.once.Do(func() { r.host = linuxHost{} })
	for _, isolation := range []string{"", "unsandboxed", "sandboxed", "ci"} {
		s := spec(t, "touch ran")
		s.Isolation = isolation
		s.Record = func(contract.Custody) error {
			t.Fatal("took custody without a kernel boundary")
			return nil
		}
		_, err := r.Start(t.Context(), s)
		var failure *contract.CauseError
		if !errors.As(err, &failure) || failure.Cause.Class != "host" || failure.Cause.Code != "launch_unavailable" {
			t.Fatalf("isolation %q: %v", isolation, err)
		}
	}
}

// Linux refuses exec while a writer holds the executable open (ETXTBSY).
func TestBusyExecutableIsAHostFailure(t *testing.T) {
	for _, role := range []string{"command", "sidecar"} {
		t.Run(role, func(t *testing.T) {
			s := spec(t, "touch ran")
			if err := os.Mkdir(s.Dirs.Work, 0700); err != nil {
				t.Fatal(err)
			}
			path := filepath.Join(s.Dirs.Work, "tool")
			if err := os.WriteFile(path, []byte("#!/bin/sh\ntouch ran\n"), 0700); err != nil {
				t.Fatal(err)
			}
			writer, err := os.OpenFile(path, os.O_WRONLY, 0)
			if err != nil {
				t.Fatal(err)
			}
			defer writer.Close()
			if role == "command" {
				s.Command = []string{path}
			} else {
				s.Sidecars = []contract.Sidecar{{Name: "helper", Command: []string{path}}}
			}
			r := New(Config{})
			var logs, replay logBuf
			s.Logs = &logs
			p := start(t, r, s)
			check := func(p contract.Process, output *logBuf) {
				t.Helper()
				exit := waitExitOf(t, p, 10*time.Second)
				c := exit.Cause
				if c == nil || c.Class != "host" || c.Code != "launch_busy" || c.Reason == "" || strings.Contains(c.Reason, path) {
					t.Fatalf("busy %s: %+v", role, c)
				}
				if got := output.String(); got != "mycelium: "+c.Code+": "+c.Reason+"\n" {
					t.Fatalf("busy %s log %q", role, got)
				}
			}
			check(p, &logs)
			adopted, err := r.Adopt(t.Context(), p.Custody(), &replay, 0)
			if err != nil {
				t.Fatal(err)
			}
			check(adopted, &replay)
			record, err := os.ReadFile(exitPath(s.Dirs.Root))
			if err != nil || !bytes.Contains(record, []byte(path)) {
				t.Fatalf("private exit record lost the executable diagnostic: %v", err)
			}
			if _, err := os.Stat(filepath.Join(s.Dirs.Work, "ran")); !os.IsNotExist(err) {
				t.Fatalf("command ran despite a busy %s: %v", role, err)
			}
		})
	}
}

func TestIsolatedBuildSetupDiagnosticsStayLocal(t *testing.T) {
	for _, setupFails := range []bool{true, false} {
		t.Run(strconv.FormatBool(setupFails), func(t *testing.T) {
			root := t.TempDir()
			exe, err := os.Executable()
			if err != nil {
				t.Fatal(err)
			}
			tool := filepath.Join(root, "fixture-confiner")
			script := "#!/bin/sh\nwhile [ \"$1\" != -- ]; do shift; done\nshift\nexec \"$@\"\n"
			if setupFails {
				script = "#!/bin/sh\nprintf 'fixture bind denied\\n%02000dignored-tail\\n' 0 >&2\nexit 125\n"
			}
			if err := os.WriteFile(tool, []byte(script), 0700); err != nil {
				t.Fatal(err)
			}
			p := plan{Exe: exe, Dirs: contract.AttemptDirs{Root: root},
				Members: []member{{Dir: root, Argv: []string{"/bin/sh", "-c", "printf 'fixture installer stderr' >&2; exit 1"}}},
				Policy:  policy{IsolatedBuild: true, Enforcer: "bwrap", Tool: tool}}
			data, err := json.Marshal(p)
			if err != nil {
				t.Fatal(err)
			}
			path := planPath(root)
			if err := os.WriteFile(path, data, 0600); err != nil {
				t.Fatal(err)
			}
			exit, err := os.OpenFile(os.DevNull, os.O_WRONLY, 0)
			if err != nil {
				t.Fatal(err)
			}
			defer exit.Close()
			var stdout, stderr bytes.Buffer
			cmd := exec.CommandContext(t.Context(), exe, childArg, "supervise", path)
			cmd.ExtraFiles, cmd.Stdin = []*os.File{exit}, strings.NewReader(goAhead)
			cmd.Stdout, cmd.Stderr = &stdout, &stderr
			if err := cmd.Run(); err == nil {
				t.Fatal("fixture must fail")
			}
			if setupFails {
				if !strings.Contains(stderr.String(), "fixture bind denied") || stderr.Len() > 1200 || stdout.Len() != 0 {
					t.Fatalf("wanted bounded setup stderr in the local log only, got stderr length %d and stdout %q", stderr.Len(), &stdout)
				}
			} else if stderr.Len() != 0 || stdout.String() != "fixture installer stderr" {
				t.Fatalf("installer output must stay in its own stream: stdout %q, stderr %q", &stdout, &stderr)
			}
		})
	}
}

func TestLegacyReleaseCgroupProof(t *testing.T) {
	root := t.TempDir()
	ref := contract.AttemptRef{Job: "historical", Attempt: 1}
	claims := []contract.LegacyRelease{{Ref: ref, Session: "original"}}
	other := contract.AttemptRef{Job: "still-running", Attempt: 1}
	group := func(parent, name, population string) {
		t.Helper()
		dir := filepath.Join(root, parent, name)
		if err := os.MkdirAll(dir, 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, "cgroup.events"), []byte("populated "+population+"\n"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	group("current", attemptCgroup(other), "1")
	group("old", attemptCgroup(ref), "1")
	check := func(want []contract.LegacyRelease) {
		t.Helper()
		proof, err := legacyReleasesWithoutTrees(context.Background(), root, claims)
		if !slices.Equal(proof, want) || err != nil {
			t.Fatalf("legacy proof = %+v, %v; want %+v", proof, err, want)
		}
	}
	check(nil)
	group("old", attemptCgroup(ref), "0")
	check(claims)
	group("old", "attempt-env-builder-0", "1")
	check(nil)
	group("old", "attempt-env-builder-0", "0")
	check(claims)
	group("old", attemptCgroup(ref), "unknown")
	if proof, err := legacyReleasesWithoutTrees(context.Background(), root, claims); err == nil || len(proof) != 0 {
		t.Fatalf("malformed kernel evidence accepted: %+v, %v", proof, err)
	}
}

func TestAttemptInheritsOOMScore(t *testing.T) {
	for _, score := range []int{500, 1000} {
		t.Run(strconv.Itoa(score), func(t *testing.T) {
			var logs logBuf
			s := spec(t, "cat /proc/self/oom_score_adj")
			s.OOMScoreAdj, s.Logs = score, &logs
			p := start(t, New(Config{}), s)
			if exit := waitExitOf(t, p, 5*time.Second); exit.Code != 0 || exit.Signaled {
				t.Fatalf("attempt exited %+v", exit)
			}
			if got := strings.TrimSpace(logs.String()); got != strconv.Itoa(score) {
				t.Fatalf("command inherited oom_score_adj %q, want %d", got, score)
			}
		})
	}
}

func TestCgroupOOMAttribution(t *testing.T) {
	const limit = 64 << 20
	for _, tc := range []struct {
		name            string
		events          string
		killed, atLimit bool
		adopted         bool
	}{
		{"host victim", "oom 0\noom_kill 1\n", true, false, false},
		{"local allocation failure then host kill", "oom 1\noom_kill 1\noom_group_kill 0\n", true, false, false},
		{"attempt cap", "oom 1\noom_kill 1\noom_group_kill 1\n", true, true, false},
		{"group event without a victim", "oom 1\noom_group_kill 1\n", true, false, false},
		{"allocation failed without a kill", "oom 1\noom_kill 0\n", false, false, false},
		{"cap without group counter", "oom 1\noom_kill 1\n", true, true, false},
		{"adopted cap", "oom 1\noom_kill 1\noom_group_kill 1\n", true, true, true},
		{"adopted host victim", "oom 0\noom_kill 1\noom_group_kill 1\n", true, false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			plan := &plan{Dirs: contract.AttemptDirs{Root: t.TempDir()}, MemoryLimit: limit}
			g := oomFixture(t, plan, tc.adopted)
			if err := os.WriteFile(filepath.Join(g.path, "memory.events"), []byte(tc.events), 0600); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(g.path, "memory.peak"), []byte(strconv.Itoa(limit)), 0600); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(g.path, "cgroup.events"), []byte("populated 0\n"), 0600); err != nil {
				t.Fatal(err)
			}
			p := newProcess(nil, plan, g, 0, "")
			p.watch(func() error { return nil })
			exit := <-p.Done()
			if exit.OOM != tc.killed || exit.MemoryLimitHit != tc.atLimit || exit.RAMPeak != limit {
				t.Fatalf("exit %+v for events %q", exit, tc.events)
			}
		})
	}
}

func oomFixture(t *testing.T, p *plan, adopted bool) *cgroupGroup {
	t.Helper()
	slice := t.TempDir()
	outer := filepath.Join(slice, attemptCgroup(p.Ref))
	if adopted {
		if err := os.Mkdir(outer, 0700); err != nil {
			t.Fatal(err)
		}
		leaf := &cgroupGroup{path: outer}
		if err := leaf.pin(); err != nil {
			t.Fatal(err)
		}
		p.KernelGroup, p.Cgroup = true, leaf.id()
		c := contract.Custody{Group: leaf.id(), Dirs: p.Dirs}
		leaf.releaseHandle()
		opened, err := (linuxHost{slice: slice}).openGroup(c, p, false)
		if err != nil {
			t.Fatal(err)
		}
		return opened.(*cgroupGroup)
	}
	g, err := newCgroup(slice, p)
	if err != nil {
		t.Fatal(err)
	}
	for _, dir := range []string{outer, g.path} {
		// The fixture creates regular files where cgroupfs supplies controls.
		control := filepath.Join(dir, "memory.oom.group")
		if err := os.Chmod(control, 0600); err != nil {
			t.Fatal(err)
		}
		if got, err := os.ReadFile(control); err != nil || string(got) != "1" {
			t.Fatalf("missing group kill boundary at %s: %q, %v", dir, got, err)
		}
	}
	if filepath.Dir(g.path) != outer {
		t.Fatal("memory limit shares the host kill boundary")
	}
	return g
}

// A cgroup memory cap kills inside its attempt only: a sibling attempt and
// the worker keep running.
func TestCgroupCapKillsOnlyItsAttempt(t *testing.T) {
	slice := testSlice()
	if slice == "" {
		t.Skip("needs a delegated cgroup v2 slice: run under systemd-run --user --scope -p Delegate=yes with RUNTIME_TEST_SLICE=self")
	}
	r := New(Config{Slice: slice})
	sibling := start(t, r, spec(t, "sleep 30"))
	if c := sibling.Custody(); !strings.HasPrefix(c.Group, "cgroup:") {
		t.Fatalf("custody group %q", c.Group)
	}
	hog := spec(t, `perl -e '$x = "a" x (256*1024*1024); sleep 30'`)
	hog.MemoryLimit = 64 << 20
	// The kill lands between samples; memory.peak still shows the charge.
	if e := waitExitOf(t, start(t, r, hog), 20*time.Second); !e.OOM || !e.MemoryLimitHit || e.RAMPeak < hog.MemoryLimit/2 {
		t.Fatalf("exit %+v", e)
	}
	select {
	case e := <-sibling.Done():
		t.Fatalf("sibling ended: %+v", e)
	case <-time.After(200 * time.Millisecond):
	}
	if rd, err := sibling.Reading(); err != nil || !rd.Clean {
		t.Fatalf("sibling reading %+v %v", rd, err)
	}
	if err := sibling.Freeze(); err != nil {
		t.Fatal(err)
	}
	if err := sibling.Thaw(true); err != nil {
		t.Fatal(err)
	}
}

// The Landlock path, used where namespaces are refused, enforces the same
// policy: the token is unreadable even inside a read root that is granted,
// sandboxed work writes only its folders and opens no network socket.
func TestLandlockConfinement(t *testing.T) {
	if landlockABI() < 1 {
		t.Skip("kernel has no Landlock")
	}
	secretDir := t.TempDir()
	token := secretDir + "/token"
	os.WriteFile(token, []byte("fleet-secret"), 0o600)
	os.WriteFile(secretDir+"/data", []byte("data-ok"), 0o600)
	exe, _ := os.Executable()
	r := &Runner{cfg: Config{Hide: []string{token}}}
	r.once.Do(func() { r.exe, r.host = exe, linuxHost{enforcer: "landlock"} })
	// Package managers move files between folders (uv, pip): Landlock
	// refuses that unless the policy grants it (EXDEV).
	script := `cat ` + token + ` ` + secretDir + `/data; touch /var/tmp/landlock-escape-$$ && echo wrote-outside; perl -e 'use Socket; socket(S, PF_INET, SOCK_STREAM, 0) or die "socket denied\n"; print "socket ok\n"'; mkdir -p a b && echo x > a/f && perl -e 'rename("a/f", "b/f") or die "rename: $!\n"; print "moved-between-folders\n"'; echo done`
	for _, c := range []struct{ isolation, want, refuse string }{
		{"sandboxed", "socket denied", "wrote-outside"},
		{"unsandboxed", "socket ok", ""},
	} {
		t.Run(c.isolation, func(t *testing.T) {
			var logs logBuf
			s := spec(t, script)
			s.Isolation, s.Logs, s.ReadRoots = c.isolation, &logs, []string{secretDir}
			waitExitOf(t, start(t, r, s), 20*time.Second)
			out := logs.String()
			if strings.Contains(out, "fleet-secret") || !strings.Contains(out, "data-ok") || !strings.Contains(out, c.want) || !strings.Contains(out, "moved-between-folders") || !strings.Contains(out, "done") || c.refuse != "" && strings.Contains(out, c.refuse) {
				t.Fatalf("output %q", out)
			}
		})
	}
}

func TestBwrapSupervisorExitLeavesLauncherInControl(t *testing.T) {
	for _, tc := range []struct {
		sandbox, cooperative, dieWithParent bool
	}{
		{false, false, false},
		{true, false, true},
		{true, true, false},
	} {
		p := &plan{Policy: policy{Enforcer: "bwrap", Tool: "bwrap", Sandbox: tc.sandbox}}
		if tc.cooperative {
			p.Devices = []contract.Device{{Platform: "xpu"}}
		}
		args, err := confineArgv(p, []string{"launcher"})
		if err != nil || slices.Contains(args, "--die-with-parent") != tc.dieWithParent ||
			slices.Contains(args, "--unshare-pid") != tc.sandbox {
			t.Fatalf("supervisor exit policy %+v: %v, %v", tc, args, err)
		}
	}
}

// Under bubblewrap, dynamically linked programs start on merged-/usr hosts,
// where /bin and /lib64 are symlinks into /usr (seen: no sandboxed job could
// start, the loader was missing), and the hidden token stays unreadable
// inside a read grant.
func TestBwrapConfinement(t *testing.T) {
	if sandboxMode().enforcer != "bwrap" {
		t.Skip("bubblewrap cannot create namespaces here")
	}
	secretDir := t.TempDir()
	token := secretDir + "/token"
	os.WriteFile(token, []byte("fleet-secret"), 0o600)
	exe, _ := os.Executable()
	r := &Runner{cfg: Config{Hide: []string{token}}}
	r.once.Do(func() { r.exe, r.host = exe, linuxHost{enforcer: "bwrap", tool: sandboxMode().tool} })
	var logs logBuf
	s := spec(t, `cat `+token+`; python3 -c 'print("python-ok")'; echo done`)
	s.Isolation, s.Logs, s.ReadRoots = "sandboxed", &logs, []string{secretDir}
	waitExitOf(t, start(t, r, s), 20*time.Second)
	if out := logs.String(); strings.Contains(out, "fleet-secret") || !strings.Contains(out, "python-ok") || !strings.Contains(out, "done") {
		t.Fatalf("output %q", out)
	}
}

// A slice already resolved to a cgroup path stays a path, even when the
// unit it names ends in .service (seen live: every launch refused).
func TestWorkerSliceKeepsResolvedPaths(t *testing.T) {
	for in, want := range map[string]string{
		"":                                   "",
		"/sys/fs/cgroup/app.slice/w.service": "/sys/fs/cgroup/app.slice/w.service",
		"/user.slice/app.slice/w.service":    "/sys/fs/cgroup/user.slice/app.slice/w.service",
		"user.slice/app.slice/w.service":     "/sys/fs/cgroup/user.slice/app.slice/w.service",
	} {
		if got := WorkerSlice(in); got != want {
			t.Errorf("WorkerSlice(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestSessionKillsForkingThreadsAfterLeaderExit(t *testing.T) {
	// Fork after the leader exits, then allocate only in the surviving
	// thread so the child cannot put the attempt over its cap.
	s := spec(t, `exec python3 -c '
import ctypes, os, threading, time
def worker():
    with open("pids", "w", buffering=1) as out:
        print(os.getpid(), file=out)
        while not os.path.exists("go"):
            time.sleep(.01)
        child = os.fork()
        if not child:
            time.sleep(5)
            os._exit(0)
        print(child, file=out)
        memory = b"x" * (128 * 1024 * 1024)
        os.waitpid(child, 0)
        os._exit(0)
threading.Thread(target=worker).start()
ctypes.CDLL(None).pthread_exit(None)
'`)
	s.Isolation = "unsandboxed"
	s.MemoryLimit = 64 << 20
	p := start(t, New(Config{}), s)
	path := filepath.Join(s.Dirs.Work, "pids")
	waitFor(t, "zombie leader with a forking sibling", func() bool {
		pids := readPids(t, path)
		if len(pids) == 0 {
			return false
		}
		f, err := statFields(pids[0])
		return err == nil && f[0] == "Z" && f[17] != "1"
	})
	leader := readPids(t, path)[0]
	if live, err := sameProcess(leader, ""); err != nil || !live {
		t.Errorf("thread group considered dead: %v", err)
	}
	if err := os.WriteFile(filepath.Join(s.Dirs.Work, "go"), nil, 0600); err != nil {
		t.Fatal(err)
	}
	exit := waitExitOf(t, p, 10*time.Second)
	pids := readPids(t, path)
	if len(pids) != 2 || !exit.MemoryLimitHit || !exit.OOM || exit.RAMPeak <= s.MemoryLimit {
		t.Fatalf("surviving thread exceeded the memory cap: pids %v, exit %+v", pids, exit)
	}
	for _, pid := range pids {
		f, err := statFields(pid)
		if err == syscall.ESRCH || err == nil && f[0] == "Z" && f[17] == "1" {
			continue
		}
		t.Errorf("descendant %d survived session cleanup: %v, %v", pid, f, err)
	}
}

// A stopped supervisor cannot collect the exit receipt. Kill must
// resume it and leave it alive to collect a concurrently forking payload.
func TestKillResumesStoppedSubreaper(t *testing.T) {
	s := spec(t, "touch ready; while true; do sleep .05; done")
	p := start(t, New(Config{}), s)
	waitFor(t, "payload started", func() bool { _, err := os.Stat(filepath.Join(s.Dirs.Work, "ready")); return err == nil })
	if err := p.Freeze(); err != nil {
		t.Fatal(err)
	}
	if err := p.Kill(); err != nil {
		t.Fatal(err)
	}
	waitExitOf(t, p, 3*time.Second)
	if !New(Config{}).(*Runner).Exited(p.Custody()) {
		t.Fatal("subreaper did not record its drain")
	}
}
