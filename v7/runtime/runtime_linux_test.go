package runtime

import (
	"os"
	"strconv"
	"strings"
	"testing"
	"time"
)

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
	if e := waitExitOf(t, start(t, r, hog), 20*time.Second); !e.OOM || e.RAMPeak < hog.MemoryLimit/2 {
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

func TestLandlockPlainReadOnlyCache(t *testing.T) {
	if landlockABI() < 3 {
		t.Skip("kernel needs Landlock ABI 3")
	}
	cache := t.TempDir()
	wheel := cache + "/wheel"
	if err := os.WriteFile(wheel, []byte("verified"), 0600); err != nil {
		t.Fatal(err)
	}
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	r := &Runner{}
	r.once.Do(func() { r.exe, r.host = exe, linuxHost{enforcer: "landlock"} })
	s := spec(t, `
		set -e
		test "$(cat "$1")" = verified
		if (echo change >> "$1") 2>/dev/null; then exit 99; fi
		if ln "$1" linked 2>/dev/null && (echo change >> linked) 2>/dev/null; then exit 98; fi
		echo own > own-file
	`)
	s.Command = append(s.Command, "fixture", wheel)
	s.ReadOnly = []string{cache}
	if exit := waitExitOf(t, start(t, r, s), 5*time.Second); exit.Code != 0 || exit.Signaled {
		t.Fatalf("cache read or attempt write failed, or cache was writable: %+v", exit)
	}
	if b, err := os.ReadFile(wheel); err != nil || string(b) != "verified" {
		t.Fatalf("shared cache was changed: %q, %v", b, err)
	}
}
