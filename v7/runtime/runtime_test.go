//go:build darwin || linux

package runtime

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"golang.org/x/sys/unix"

	"mycelium/v7/contract"
	"mycelium/v7/internal/testhost"
)

var serviceRole func() // a Linux worker under systemd

// The test binary doubles as the attempt supervisor and launcher (RunChild),
// as a sidecar HTTP server, and as a worker process that starts an attempt
// and exits (the restart test).
func TestMain(m *testing.M) {
	Version = "monitor-test"
	RunTestChild()
	if len(os.Args) >= 5 && os.Args[len(os.Args)-4] == "monitor-probe" {
		os.Exit(probeMonitor())
	}
	switch os.Getenv("RUNTIME_TEST_ROLE") {
	case "serve":
		if os.Getenv("RUNTIME_TEST_TRANSIENT") != "" {
			// This allocation disappears before the first readiness probe.
			b, err := unix.Mmap(-1, 0, 32<<20, unix.PROT_READ|unix.PROT_WRITE, unix.MAP_PRIVATE|unix.MAP_ANON)
			if err != nil {
				panic(err)
			}
			for i := 0; i < len(b); i += 4096 {
				b[i] = 1
			}
			if err := unix.Munmap(b); err != nil {
				panic(err)
			}
		}
		if d, err := time.ParseDuration(os.Getenv("RUNTIME_TEST_DELAY")); err == nil {
			time.Sleep(d) // not ready until then
		}
		l, err := net.Listen("tcp", "127.0.0.1:"+os.Getenv("MYCE_SIDECAR_PORT"))
		if err != nil {
			os.Exit(3)
		}
		http.Serve(l, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { fmt.Fprint(w, "ok") }))
	case "heavy": // takes the kernel a while to tear down
		b := make([]byte, 1<<30)
		for i := 0; i < len(b); i += 4096 {
			b[i] = 1
		}
		fmt.Println("ready")
		select {}
	case "service":
		serviceRole()
	case "relay-supervisor-diagnostics":
		relaySupervisorDiagnostics(os.Stdin)
		os.Exit(0)
	case "worker":
		var s contract.ProcessSpec
		json.Unmarshal([]byte(os.Getenv("RUNTIME_TEST_SPEC")), &s)
		r := New(Config{Slice: testSlice(), Installed: s.PlainPayload})
		if s.EnvOverlay != nil {
			p, ok := r.(interface {
				PrepareOverlay(context.Context, *contract.EnvironmentOverlay, string, string) error
			})
			if !ok {
				fmt.Fprintln(os.Stderr, "test runner does not support overlay preparation")
				os.Exit(1)
			}
			if err := p.PrepareOverlay(context.Background(), s.EnvOverlay, s.Dirs.Root, s.Isolation); err != nil {
				fmt.Fprintln(os.Stderr, err)
				os.Exit(1)
			}
		}
		proc, err := r.Start(context.Background(), s)
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		json.NewEncoder(os.Stdout).Encode(proc.Custody())
		os.Exit(0)
	}
	os.Exit(testhost.Run(m))
}

// Stand in for sudo or bubblewrap at the actual exec boundary, before
// either tool can close files itself. No nested sandbox or root required.
func probeMonitor() int {
	dir, err := os.Getwd()
	if err != nil || dir != "/" {
		fmt.Println("monitor cwd", dir, err)
		return 1
	}
	entries, err := os.ReadDir("/dev/fd")
	if err != nil {
		fmt.Println(err)
		return 1
	}
	for _, entry := range entries {
		fd, err := strconv.Atoi(entry.Name())
		if err != nil || fd < 3 {
			continue
		}
		flags, err := unix.FcntlInt(uintptr(fd), unix.F_GETFD, 0)
		if err != unix.EBADF && (err != nil || flags&unix.FD_CLOEXEC == 0) {
			fmt.Println("unexpected inherited fd", fd, err)
			return 1
		}
	}
	// Hold the monitor alive until the supervisor records its identity.
	fmt.Fprintln(os.Stderr, `{"ready":true}`)
	buf := make([]byte, len(goAhead))
	if _, err := io.ReadFull(os.Stdin, buf); err != nil || string(buf) != goAhead {
		fmt.Println("monitor handshake", err)
		return 1
	}
	// The probe runs the same executable as the supervisor. Read the
	// worker-owned receipt while its PID and birth can still be verified.
	root := filepath.Dir(os.Args[len(os.Args)-1])
	raw, err := os.ReadFile(jobMonitorPath(root))
	if err != nil {
		fmt.Println(err)
		return 1
	}
	var receipt jobMonitor
	if err := json.Unmarshal(raw, &receipt); err != nil {
		fmt.Println(err)
		return 1
	}
	hash, hashErr := supervisorCodeHash()
	birth, birthErr := birthOf(os.Getpid())
	if hashErr != nil || birthErr != nil || receipt.PID != os.Getpid() || receipt.Birth != birth ||
		receipt.SupervisorVersion != "monitor-test" || hash == "" || receipt.SupervisorCodeHash != hash || !receipt.MonitorIsolated {
		fmt.Println("monitor receipt", receipt, hashErr, birthErr)
		return 1
	}
	fmt.Fprintln(os.Stderr, `{"code":0}`)
	return 0
}

func TestRelativePathUsesMemberDirectory(t *testing.T) {
	dir := t.TempDir()
	want := filepath.Join(dir, "member-tool")
	if err := os.WriteFile(want, nil, 0700); err != nil {
		t.Fatal(err)
	}
	if got, err := lookPath("member-tool", []string{"PATH=."}, dir); err != nil || got != want {
		t.Fatalf("resolved %q, %v, want %q", got, err, want)
	}
}

func TestMonitorInheritance(t *testing.T) {
	var legacy jobMonitor
	if err := json.Unmarshal([]byte(`{"PID":123,"Birth":"456"}`), &legacy); err != nil || legacy != (jobMonitor{PID: 123, Birth: "456"}) {
		t.Fatalf("legacy monitor must be unattested: %+v, %v", legacy, err)
	}
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	root := t.TempDir()
	// Use the job-account pipe layout with a substitute confiner on both OSes.
	p := plan{
		Exe:     "monitor-probe",
		Dirs:    contract.AttemptDirs{Root: root},
		Members: []member{{Dir: root}},
		Policy:  policy{Enforcer: "bwrap", Tool: exe, JobUser: "probe"},
	}
	data, err := json.Marshal(p)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(planPath(root), data, 0600); err != nil {
		t.Fatal(err)
	}
	foreign, err := os.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer foreign.Close()
	cmd := exec.CommandContext(t.Context(), exe, childArg, "supervise", planPath(root))
	cmd.Dir = root
	cmd.Env = []string{}
	cmd.Stdin = strings.NewReader(goAhead)
	// Leave a gap so ordinary pipe setup cannot overwrite the foreign fd.
	cmd.ExtraFiles = make([]*os.File, 30)
	exit, err := os.CreateTemp(root, "exit")
	if err != nil {
		t.Fatal(err)
	}
	defer exit.Close()
	cmd.ExtraFiles[0], cmd.ExtraFiles[29] = exit, foreign
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("monitor: %v\n%s", err, out)
	}
}

// testSlice is a delegated cgroup slice when the Linux test runs inside one,
// resolved before the first runner moves this process into a leaf.
var testSlice = sync.OnceValue(func() string {
	slice := os.Getenv("RUNTIME_TEST_SLICE")
	if slice == "self" {
		slice, _ = ownCgroup()
	}
	return slice
})

type logBuf struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (l *logBuf) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.Write(p)
}

func (l *logBuf) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.String()
}

var attempts atomic.Int64

func spec(t *testing.T, script string) contract.ProcessSpec {
	t.Helper()
	return specIn(t, t.TempDir(), script)
}

func specIn(t *testing.T, root, script string) contract.ProcessSpec {
	t.Helper()
	root, err := filepath.EvalSymlinks(root)
	if err != nil {
		t.Fatal(err)
	}
	dirs := contract.AttemptDirs{Root: root, Work: filepath.Join(root, "work"), Tmp: filepath.Join(root, "tmp"), Checkpoint: filepath.Join(root, "checkpoint"), Scratch: filepath.Join(root, "scratch")}
	return contract.ProcessSpec{
		Ref:     contract.AttemptRef{Job: "job-" + strings.ToLower(strings.ReplaceAll(t.Name(), "/", "-")), Attempt: int(attempts.Add(1))},
		Dirs:    dirs,
		Command: []string{"/bin/sh", "-c", script},
		Env:     map[string]string{"PATH": "/usr/bin:/bin:/usr/sbin:/sbin", "MYCE_TOKEN": "secret-token", "MYCE_QUEUE": "http://queue"},
		Cores:   1,
	}
}

func start(t *testing.T, r contract.Runner, s contract.ProcessSpec) contract.Process {
	t.Helper()
	proc, err := r.Start(context.Background(), s)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { proc.Kill() })
	return proc
}

func waitExitOf(t *testing.T, proc contract.Process) contract.Exit {
	t.Helper()
	select {
	case e := <-proc.Done():
		return e
	case <-testhost.LastCall(t):
		if p, ok := proc.(*process); ok {
			if p.TreeExitAt().IsZero() {
				t.Fatalf("tree exit unconfirmed (supervisor live: %t)", p.LiveTree())
			}
			select {
			case <-p.finished:
				t.Fatal("exit delivery pending")
			default:
				t.Fatal("tree exited, log drain pending")
			}
		}
		t.Fatal("attempt exit unconfirmed")
	}
	return contract.Exit{}
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	for last := testhost.LastCall(t); !cond(); {
		select {
		case <-last:
			t.Fatalf("still waiting for %s", what)
		case <-time.After(20 * time.Millisecond):
		}
	}
}

func alive(pid int) bool {
	ok, _ := sameProcess(pid, "")
	return ok
}

func readPids(t *testing.T, path string) []int {
	data, _ := os.ReadFile(path)
	var pids []int
	for _, f := range strings.Fields(string(data)) {
		if n, err := strconv.Atoi(f); err == nil {
			pids = append(pids, n)
		}
	}
	return pids
}

func TestExitCodeAndLogs(t *testing.T) {
	var logs logBuf
	s := spec(t, `echo "token=${MYCE_TOKEN:-none} queue=${MYCE_QUEUE:-none} tmp=$TMPDIR"; exit 3`)
	s.Logs = &logs
	s.Dirs.Checkpoint = "" // as an environment build runs: no checkpoint directory
	e := waitExitOf(t, start(t, New(Config{}), s))
	if e.Code != 3 || e.Signaled {
		t.Fatalf("exit %+v", e)
	}
	want := "token=none queue=none tmp=" + s.Dirs.Tmp
	if !strings.Contains(logs.String(), want) {
		t.Fatalf("logs %q, want %q", logs.String(), want)
	}
	if data, _ := os.ReadFile(logPath(s.Dirs.Root)); !strings.Contains(string(data), want) {
		t.Fatalf("log file %q", data)
	}
}

func TestTreeExitPrecedesBlockedLogRelay(t *testing.T) {
	reader, writer := io.Pipe()
	defer reader.Close()
	defer writer.Close()
	s := spec(t, "echo finished")
	s.Logs = writer
	proc := start(t, New(Config{}), s).(*process)
	select {
	case <-proc.gone:
		if proc.TreeExitAt().IsZero() {
			t.Fatal("missing exit time")
		}
	case <-testhost.LastCall(t):
		t.Fatal("blocked log relay hid process exit")
	}
	select {
	case <-proc.finished:
		t.Fatal("reported completion before draining logs")
	default:
	}
	buf := make([]byte, len("finished\n"))
	if _, err := io.ReadFull(reader, buf); err != nil || string(buf) != "finished\n" {
		t.Fatalf("relay returned %q: %v", buf, err)
	}
	if exit := waitExitOf(t, proc); !exit.At.Equal(proc.TreeExitAt()) {
		t.Fatalf("exit time changed during log drain: %v", exit.At)
	}
}

func TestDiscardOutputDrainsBothStreams(t *testing.T) {
	var logs logBuf
	s := spec(t, "yes PRIVATE_OUTPUT_MARKER | head -c 524288; yes PRIVATE_STDERR_MARKER | head -c 524288 >&2; exit 4")
	s.Logs, s.DiscardOutput = &logs, true
	if exit := waitExitOf(t, start(t, New(Config{}), s)); exit.Code != 4 || exit.Cause != nil {
		t.Fatalf("exit %+v", exit)
	}
	if logs.String() != "" {
		t.Fatal("output reached the worker")
	}
	if _, err := os.Stat(logPath(s.Dirs.Root)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected no attempt log, got %v", err)
	}
}

func TestInstallerLogsAreStreamedWithoutSpool(t *testing.T) {
	var logs logBuf
	s := spec(t, "echo private-installer-output >&2; exit 3")
	s.Logs, s.StreamLogsOnly = &logs, true
	if exit := waitExitOf(t, start(t, New(Config{}), s)); exit.Code != 3 {
		t.Fatalf("exit %+v", exit)
	}
	if !strings.Contains(logs.String(), "private-installer-output") {
		t.Fatalf("installer output did not reach the worker: %q", logs.String())
	}
	if _, err := os.Stat(logPath(s.Dirs.Root)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected no installer output spool, got %v", err)
	}
}

// A tree with grandchildren, daemons among them that leave the session
// (once and by double fork), is killed whole and nothing survives.
func TestKillWholeTree(t *testing.T) {
	s := spec(t, `
sleep 300 & echo $! >> pids
sh -c 'sleep 300 & echo $! >> pids; wait' & echo $! >> pids
perl -e 'use POSIX; if (fork()==0) { POSIX::setsid(); open F, ">>pids"; print F "$$\n"; close F; sleep 300 }' 2>/dev/null
perl -e 'use POSIX; if (fork()==0) { POSIX::setsid(); if (fork()==0) { open F, ">>pids"; print F "$$\n"; close F; sleep 300 } exit }' 2>/dev/null
echo $$ >> pids
wait`)
	proc := start(t, New(Config{}), s)
	pidFile := filepath.Join(s.Dirs.Work, "pids")
	waitFor(t, "six processes", func() bool { return len(readPids(t, pidFile)) >= 6 })
	pids := readPids(t, pidFile)
	if err := proc.Kill(); err != nil {
		t.Fatal(err)
	}
	e := waitExitOf(t, proc)
	if !e.Signaled {
		t.Fatalf("exit %+v", e)
	}
	for _, pid := range pids {
		if alive(pid) {
			out, _ := exec.Command("ps", "-o", "pid,ppid,command", "-p", strconv.Itoa(pid)).Output()
			t.Errorf("pid %d survived the kill: %s", pid, out)
		}
	}
}

// A kill that lands while daemons are forking ends them all: a child forked
// as its parent exits is not yet readable, or not yet listed, and the kill
// waits for it instead of reporting an empty tree.
func TestKillDuringForks(t *testing.T) {
	for i := range 5 {
		tag := fmt.Sprintf("myce-fork-%d-%d", os.Getpid(), i)
		t.Cleanup(func() { exec.Command("pkill", "-9", "-f", tag).Run() })
		s := spec(t, `while true; do perl -e 'use POSIX; if (fork()==0) { POSIX::setsid(); if (fork()==0) { $0="`+tag+`"; sleep 300 } exit }'; done`)
		proc := start(t, New(Config{}), s)
		time.Sleep(time.Duration(50+40*i) * time.Millisecond)
		if err := proc.Kill(); err != nil {
			t.Fatalf("round %d: kill during fork: %v (cause: %v)", i, err, errors.Unwrap(err))
		}
		waitExitOf(t, proc)
		time.Sleep(100 * time.Millisecond) // a missed child becomes visible once scheduled
		if out, _ := exec.Command("pgrep", "-f", tag).Output(); len(bytes.TrimSpace(out)) > 0 {
			t.Errorf("round %d: daemons survived the kill: %s", i, out)
		}
	}
}

// Main's exit ends the attempt even when a background child lives on: the
// exit is recorded and the child is killed with the tree.
func TestMainExitEndsAttemptWithBackgroundChild(t *testing.T) {
	s := spec(t, `
sleep 300 & echo $! > bg
perl -e 'use POSIX; if (fork()==0) { POSIX::setsid(); open F, ">>bg"; print F "$$\n"; close F; sleep 12 }'
while [ "$(wc -l < bg)" -lt 2 ]; do sleep 0.01; done
exit 4`)
	e := waitExitOf(t, start(t, New(Config{}), s))
	if e.Code != 4 {
		t.Fatalf("exit %+v", e)
	}
	pids := readPids(t, filepath.Join(s.Dirs.Work, "bg"))
	if len(pids) != 2 {
		t.Fatalf("expected an ordinary child and a detached child: %v", pids)
	}
	for _, pid := range pids {
		if alive(pid) {
			t.Errorf("background child %d survived", pid)
		}
	}
}

type yieldProbe struct {
	group
	gaveWay bool
}

func (p *yieldProbe) background(on bool, _ float64) error {
	p.gaveWay = on
	return nil
}

// Adopted processes also use the launch plan saved by the first worker.
// A job in the background was credited all the time it ran, and one that keeps
// starting short commands far more than the kernel saw anything of it wait. So
// a job that hangs never reached its time limit.
func TestOnlyTimeWithoutAProcessorIsCredited(t *testing.T) {
	for _, tc := range []struct {
		name string
		use  usage
		want time.Duration
	}{
		{"it runs most of the time", usage{cpu: 3.72, runnable: 4.01}, 290 * time.Millisecond},
		{"four threads that take turns with others", usage{cpu: 8, runnable: 16}, 2 * time.Second},
		{"estimated from commands that ended", usage{cpu: 1, runnable: 3.5, pressed: 450 * time.Millisecond}, 450 * time.Millisecond},
		{"four that share the one core they may use", usage{cpu: 4, runnable: 16, cores: 1}, 0},
	} {
		p, now := &process{}, time.Now()
		p.wait(usage{}, now)
		if p.wait(tc.use, now.Add(4*time.Second)); (p.waited - tc.want).Abs() > 20*time.Millisecond {
			t.Errorf("%s: credited %v, want %v", tc.name, p.waited, tc.want)
		}
	}
}

func TestSharedHostPriorityPolicy(t *testing.T) {
	for _, initial := range []bool{true, false} {
		g := &yieldProbe{gaveWay: !initial}
		p := &process{g: g, plan: &plan{Background: initial}}
		if err := p.Background(true, 0); err != nil || !g.gaveWay {
			t.Fatalf("initial background=%v, gave way=%v: %v", initial, g.gaveWay, err)
		}
		if err := p.Background(false, 0); err != nil || g.gaveWay != initial {
			t.Fatalf("initial background=%v, back to %v: %v", initial, g.gaveWay, err)
		}
	}
}

// Terminate reaches main as SIGTERM through the supervisor; main's own exit
// code is reported.
func TestTerminateReachesMain(t *testing.T) {
	s := spec(t, `trap 'exit 7' TERM; touch ready; while true; do sleep 0.05; done`)
	proc := start(t, New(Config{}), s)
	waitFor(t, "trap installed", func() bool { _, err := os.Stat(filepath.Join(s.Dirs.Work, "ready")); return err == nil })
	if err := proc.Terminate(); err != nil {
		t.Fatal(err)
	}
	if e := waitExitOf(t, proc); e.Code != 7 {
		t.Fatalf("exit %+v", e)
	}
}

// A worker process starts an attempt and exits; a new worker adopts the
// tree from the custody record and gets its exact exit, and its log carries
// on from the bytes it already held with what the tree printed meanwhile.
func TestAdoptAfterWorkerRestart(t *testing.T) {
	testAdoptAfterWorkerRestart(t, t.TempDir(), false)
}

func workerCustody(t *testing.T, s contract.ProcessSpec) contract.Custody {
	t.Helper()
	data, _ := json.Marshal(s)
	self, _ := os.Executable()
	cmd := exec.Command(self)
	cmd.Env = append(os.Environ(), "RUNTIME_TEST_ROLE=worker", "RUNTIME_TEST_SPEC="+string(data), "RUNTIME_TEST_SLICE="+testSlice())
	out, err := cmd.Output()
	if err != nil {
		t.Fatalf("worker: %v", err)
	}
	var c contract.Custody
	if err := json.Unmarshal(out, &c); err != nil {
		t.Fatal(err)
	}
	return c
}

func testAdoptAfterWorkerRestart(t *testing.T, root string, plainDarwin bool) {
	t.Helper()
	s := specIn(t, root, `echo held; echo while-down; trap 'echo adopted-output; exit 9' TERM; touch ready; while true; do sleep 0.05; done`)
	s.PlainPayload = plainDarwin
	c := workerCustody(t, s)
	if plainDarwin && !strings.HasPrefix(c.Group, "darwin-uid:") {
		t.Fatalf("expected distinct macOS UID, got %q", c.Group)
	}
	waitFor(t, "attempt running", func() bool { _, err := os.Stat(filepath.Join(s.Dirs.Work, "ready")); return err == nil })
	var logs syncBuffer
	proc, err := New(Config{Slice: testSlice()}).Adopt(context.Background(), c, &logs, int64(len("held\n")))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { proc.Kill() })
	if r, err := proc.Reading(); err != nil || r.Footprint["ram"] == 0 {
		t.Fatalf("reading %+v %v", r, err)
	}
	if err := proc.Terminate(); err != nil {
		t.Fatal(err)
	}
	if e := waitExitOf(t, proc); e.Code != 9 {
		t.Fatalf("exit %+v", e)
	}
	waitFor(t, "adopted output reaches the new worker's logs", func() bool { return strings.Contains(logs.String(), "adopted-output") })
	if got := logs.String(); !strings.HasPrefix(got, "while-down\n") || strings.Contains(got, "held") {
		t.Fatalf("adopted log %q", got)
	}
}

// slowLog is a worker's log spool on a slow disk.
type slowLog struct{ syncBuffer }

func (s *slowLog) Write(p []byte) (int, error) {
	time.Sleep(5 * time.Millisecond)
	return s.syncBuffer.Write(p)
}

// An adopted tree reports exit after its own output has drained, even
// when several installer steps used the same log file.
func TestAdoptedFastExitDeliversOnlyItsOwnWholeLog(t *testing.T) {
	const earlier = "first-step\n"
	first := spec(t, `echo first-step`)
	waitExitOf(t, start(t, New(Config{}), first))
	second := spec(t, `i=0; while [ $i -lt 4000 ]; do echo "line $i of the tail"; i=$((i+1)); done; echo last-line`)
	second.Dirs = first.Dirs
	proc := start(t, New(Config{}), second)
	waitExitOf(t, proc)
	var logs slowLog
	adopted, err := New(Config{}).Adopt(t.Context(), proc.Custody(), &logs, 0)
	if err != nil {
		t.Fatal(err)
	}
	waitExitOf(t, adopted)
	body, err := os.ReadFile(logPath(second.Dirs.Root))
	if err != nil {
		t.Fatal(err)
	}
	want, ok := strings.CutPrefix(string(body), earlier)
	if !ok || !strings.HasSuffix(want, "last-line\n") {
		t.Fatal("fixture must have both installer steps in its log")
	}
	if got := logs.String(); got != want {
		t.Fatalf("at exit the adopted log held %d bytes, want its own %d bytes", len(got), len(want))
	}
}

// A replacement worker can adopt a tree after the go-ahead and before the
// supervisor opens its log. The adoption's tail waits for the log, so the
// tree's output still reaches the replacement.
func TestAdoptBeforeTheLogExistsForwardsItsOutput(t *testing.T) {
	dir := t.TempDir()
	synctest.Test(t, func(t *testing.T) {
		p := &process{plan: &plan{Dirs: contract.AttemptDirs{Root: dir}}, gone: make(chan struct{})}
		defer close(p.gone)
		var logs bytes.Buffer
		go p.tail(&logs, 0)

		synctest.Wait() // the tail found no log yet
		const output = "printed after adoption\n"
		if err := os.WriteFile(logPath(dir), []byte(output), 0o600); err != nil {
			t.Fatal(err)
		}
		time.Sleep(2 * capPeriod)
		synctest.Wait()
		if logs.String() != output {
			t.Fatalf("forwarded %q before exit, want %q", logs.String(), output)
		}
	})
}

// No job process runs until the caller has recorded the tree's custody, and
// a failed record ends the tree before anything of the job ran: a worker
// that dies in between leaves nothing it could neither adopt nor end.
func TestJobWaitsForRecordedCustody(t *testing.T) {
	s := spec(t, `touch ran`)
	ran := func() bool { _, err := os.Stat(filepath.Join(s.Dirs.Work, "ran")); return err == nil }
	var suspended contract.Process
	s.Observe = func(p contract.Process) { suspended = p }
	s.Record = func(c contract.Custody) error {
		if suspended == nil || suspended.Ref() != c.Ref {
			t.Error("missing suspended supervisor before custody")
		} else if reading, err := suspended.Reading(); err != nil || reading.Footprint["ram"] == 0 {
			t.Errorf("missing supervisor footprint: %+v, %v", reading, err)
		}
		if c.Leader == 0 || c.Ref != s.Ref {
			t.Errorf("custody %+v", c)
		}
		time.Sleep(300 * time.Millisecond)
		if ran() {
			t.Error("the job ran before its custody was recorded")
		}
		return nil
	}
	if e := waitExitOf(t, start(t, New(Config{}), s)); e.Code != 0 || !ran() {
		t.Fatalf("exit %+v, ran %v", e, ran())
	}

	s = spec(t, `touch ran`)
	s.MemoryLimit = 1 // even the supervisor alone exceeds this cap
	var leader int
	s.Record = func(c contract.Custody) error {
		leader = c.Leader
		time.Sleep(2 * contract.MemoryPeriod)
		if !alive(leader) {
			t.Error("supervisor lost while recording custody, before the attempt began")
		}
		return errors.New("disk full")
	}
	if _, err := New(Config{}).Start(context.Background(), s); err == nil {
		t.Fatal("Start succeeded without a recorded custody")
	}
	waitFor(t, "the held supervisor ends", func() bool { return !alive(leader) })
	if ran() {
		t.Fatal("the job ran although its custody was never recorded")
	}
}

// The worker's last contact check can be long past when a paused supervisor
// resumes, so the launcher checks again right before the command.
func TestCommandBeginsOnlyBeforeItsDeadline(t *testing.T) {
	for _, late := range []bool{false, true} {
		t.Run(fmt.Sprintf("late=%t", late), func(t *testing.T) {
			s := spec(t, "touch ran")
			limit := 10 * time.Second
			if late {
				limit = 200 * time.Millisecond
			}
			s.StartBefore = func() *time.Duration {
				before := contract.SinceBoot(contract.SystemClock{}) + limit
				return &before
			}
			s.Record = func(c contract.Custody) error {
				// kill only queues the stop. An already attached launcher can
				// receive permission before the supervisor actually stops.
				if err := syscall.Kill(c.Leader, syscall.SIGSTOP); err != nil {
					return err
				}
				var status syscall.WaitStatus
				for {
					_, err := syscall.Wait4(c.Leader, &status, syscall.WUNTRACED, nil)
					if err == syscall.EINTR {
						continue
					}
					if err != nil {
						return err
					}
					// Go's Stopped is false for SIGSTOP on macOS, so read the bits.
					if status&0xff != 0x7f || syscall.Signal(status>>8) != syscall.SIGSTOP {
						return fmt.Errorf("supervisor did not stop: %v", status)
					}
					return nil
				}
			}
			proc := start(t, New(Config{}), s)
			if late {
				time.Sleep(limit)
			}
			if err := syscall.Kill(proc.Custody().Leader, syscall.SIGCONT); err != nil {
				t.Fatal(err)
			}
			e := waitExitOf(t, proc)
			_, err := os.Stat(filepath.Join(s.Dirs.Work, "ran"))
			if ran := err == nil; ran == late {
				t.Errorf("ran %t: %+v", ran, e)
			}
			if lost := e.Cause != nil && e.Cause.Code == contract.CauseContactLost && e.Cause.Class == "host"; lost != late {
				t.Errorf("exit %+v, cause %+v", e, e.Cause)
			}
		})
	}
}

func TestStartLine(t *testing.T) {
	for _, line := range []string{goAhead, goLine(nil)} {
		if got, ok := parseGo(line); !ok || got != nil {
			t.Errorf("%q gave %v, %t", line, got, ok)
		}
	}
	for _, want := range []time.Duration{-5, 0, 5} {
		if got, ok := parseGo(goLine(&want)); !ok || got == nil || *got != want {
			t.Errorf("%d gave %v, %t", want, got, ok)
		}
	}
	for _, line := range []string{"", "go", "go \n", "go x\n", attachAhead} {
		if _, ok := parseGo(line); ok {
			t.Errorf("%q authorized a start", line)
		}
	}
}

func TestHostPressureWhileRecordingCustody(t *testing.T) {
	for _, tc := range []struct {
		err  error
		code string
	}{
		{syscall.ENOSPC, contract.CauseDiskHeadroom},
		{syscall.ENOMEM, contract.CauseMemoryHeadroom},
		{syscall.EMFILE, "launch_busy"},
		{syscall.EAGAIN, "launch_busy"},
	} {
		t.Run(tc.code, func(t *testing.T) {
			s := spec(t, "touch ran")
			// This test exercises custody's host-pressure cause. Keep its
			// disposable paths on the ordinary work tree so the test does not
			// add overlay attachment teardown to the simulated pressure path.
			s.Dirs.Tmp, s.Dirs.Scratch = s.Dirs.Work, s.Dirs.Work
			s.Record = func(c contract.Custody) error {
				return &os.PathError{Op: "write", Path: "private-record", Err: tc.err}
			}
			_, err := New(Config{}).Start(t.Context(), s)
			var failure *contract.CauseError
			if !errors.Is(err, tc.err) || !errors.As(err, &failure) {
				t.Fatalf("lost host cause or OS error: %v", err)
			}
			c := failure.Cause
			if c.Operation != "launch" || c.Class != "host" || c.Code != tc.code || c.Reason == "" ||
				strings.Contains(c.Reason, "private-record") || c.LaunchFaultCode() != "" {
				t.Fatalf("public cause %+v", c)
			}
			if _, err := os.Stat(filepath.Join(s.Dirs.Work, "ran")); !os.IsNotExist(err) {
				t.Fatalf("payload ran after a failed custody write: %v", err)
			}
		})
	}
}

func TestLaunchCauseFromPreviousSupervisor(t *testing.T) {
	for _, tc := range []struct {
		record string
		class  string
		code   string
	}{
		{`{"fault":"supervisor_failed","disk_full":true}`, "host", contract.CauseDiskHeadroom},
		{`{"fault":"launcher_failed","cause":"no space left on device"}`, "host", faultLauncher},
		{`{"fault":"launcher_failed","detail":"signal_refused","errno":1,"cause":"kill /private/path"}`, "host", faultLauncher},
		{`{"fault":"command_not_started","cause":"text file busy"}`, "job", faultCommand},
		{`{"fault":"sidecar_failed","cause":"cannot allocate memory"}`, "job", faultSidecar},
	} {
		var record exitRecord
		if err := json.Unmarshal([]byte(tc.record), &record); err != nil {
			t.Fatal(err)
		}
		if c := record.cause(); c == nil || c.Class != tc.class || c.Code != tc.code || c.Class == "job" && c.Reason != record.Cause {
			t.Errorf("record %s gave %+v", tc.record, c)
		} else if c.Class == "host" && (c.DetailCode != record.Detail || record.Errno != 0 && c.Reason != record.Errno.Error()) {
			t.Errorf("record %s lost why the launch failed: %+v", tc.record, c)
		}
	}
}

// syncBuffer is a log writer the test reads while the runtime writes it.
type syncBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}
func (s *syncBuffer) String() string { s.mu.Lock(); defer s.mu.Unlock(); return s.b.String() }

// A different job now owns this PID and the entire session named by it.
// It must be able to exit normally after the stale tree has been drained.
func unrelatedSession(t *testing.T) int {
	t.Helper()
	pid, _ := sessionLeader(t)
	return pid
}

func sessionLeader(t *testing.T) (int, func()) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	t.Cleanup(cancel)
	cmd := exec.CommandContext(ctx, "cat")
	cmd.SysProcAttr = &syscall.SysProcAttr{Setsid: true}
	input, err := cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	finish := sync.OnceFunc(func() {
		input.Close()
		if err := cmd.Wait(); err != nil {
			t.Errorf("unrelated session interrupted: %v", err)
		}
	})
	t.Cleanup(finish)
	return cmd.Process.Pid, finish
}

func TestSessionLeaderExitsDuringScan(t *testing.T) {
	for _, survivor := range []bool{false, true} {
		pid, finish := sessionLeader(t)
		birth, err := birthOf(pid)
		if err != nil {
			t.Fatal(err)
		}
		// Mark lookups happen after enumeration and before the final
		// leader check. Reap the real leader in that exact interval.
		g := newSessionGroup(pid, func(int) (bool, bool) {
			finish()
			return false, true
		})
		g.birth = birth
		if survivor {
			child := unrelatedSession(t)
			b, err := birthOf(child)
			if err != nil {
				t.Fatal(err)
			}
			g.known[child] = b
		}
		members, err := g.members()
		if survivor {
			if !errors.Is(err, errUnprovenSession) {
				t.Fatalf("lost custody of a surviving member: %v, %v", members, err)
			}
		} else if err != nil || len(members) != 0 {
			t.Fatalf("leader exited during enumeration: %v, %v", members, err)
		}
	}
}

func TestSessionSignalRechecksScannedBirth(t *testing.T) {
	pid := unrelatedSession(t)
	g := newSessionGroup(pid, nil)
	g.known[pid] = "previous"
	g.signal(syscall.SIGKILL, []int{pid})
}

func TestDevCommandReservesGroupUntilLastSignal(t *testing.T) {
	for _, cancel := range []bool{false, true} {
		cmd := exec.Command("sh", "-c", "exit 7")
		lost := make(chan struct{})
		want := 7
		if cancel {
			cmd = exec.Command("sleep", "30")
			close(lost)
			want = 128 + int(syscall.SIGKILL)
		}
		cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
		member := &launchMember{cmd: cmd}
		if err := member.start(); err != nil {
			t.Fatal(err)
		}
		code, err := member.waitDevCommand(lost)
		if err != nil || code != want || cmd.ProcessState == nil {
			t.Fatalf("cancel=%v: exit %d, state %v, err %v", cancel, code, cmd.ProcessState, err)
		}
		// Signal zero probes the guard without delivering a signal. Even a
		// missing group would be treated as success if this reached killpg.
		var refused *contract.CauseError
		if err := member.signal(0); !errors.As(err, &refused) || refused.Cause.Code != "custody_unresolved" {
			t.Fatalf("group operation allowed after Wait: %v", err)
		}
	}
}

func TestAdoptRefusesReusedPID(t *testing.T) {
	s := spec(t, "true")
	os.MkdirAll(s.Dirs.Root, 0o700)
	p, err := buildPlan(s, Config{}, "/bin/true", func(bool) bool { return false }, nil)
	if err != nil {
		t.Fatal(err)
	}
	data, _ := json.Marshal(p)
	os.WriteFile(planPath(s.Dirs.Root), data, 0o600)
	pid := unrelatedSession(t)
	c := contract.Custody{Ref: s.Ref, Leader: pid, Birth: "previous", Group: "session:" + strconv.Itoa(pid), Dirs: s.Dirs}
	r := New(Config{}).(*Runner)
	// An unrelated fork or exit can leave a process unreadable during a
	// Darwin scan. Exited needs a complete scan even after spotting reuse.
	waitFor(t, "stale custody to clear while the replacement session is live", func() bool {
		return r.Exited(c)
	})
	proc, err := r.Adopt(t.Context(), c, nil, 0)
	if err != nil {
		t.Fatal(err)
	}
	if e := waitExitOf(t, proc); !lostExit(e) {
		t.Fatalf("exit %+v", e)
	}
}

func lostExit(e contract.Exit) bool {
	return e.Cause != nil && e.Cause.Class == "host" && e.Cause.Code == contract.CauseExitUnknown
}

func TestIncompleteExitReceiptDoesNotProveSuccess(t *testing.T) {
	root := t.TempDir()
	p := &process{plan: &plan{Dirs: contract.AttemptDirs{Root: root}}}
	for _, receipt := range []string{`null`, `{}`, `{"at":"2026-12-01T12:00:00Z"}`, `{"code":0}`} {
		if err := os.WriteFile(exitPath(root), []byte(receipt), 0o600); err != nil {
			t.Fatal(err)
		}
		if got := p.recordedExit(nil); !lostExit(got) {
			t.Errorf("receipt file %s gave exit %+v, want unknown host exit", receipt, got)
		}
		if got := p.recordedExit([]byte(receipt)); !lostExit(got) {
			t.Errorf("live receipt %s gave exit %+v, want unknown host exit", receipt, got)
		}
	}
	if err := os.WriteFile(exitPath(root), []byte(`{"code":0,"at":"2026-12-01T12:00:00Z"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if got := p.recordedExit(nil); got.Code != 0 || got.Cause != nil || got.At.IsZero() {
		t.Fatalf("successful receipt gave exit %+v", got)
	}
}

// A command that succeeds after its disk filled still reports success to
// the worker that started it: the supervisor sends the exit on its own
// pipe, so a record file it can't write never becomes a guessed failure.
func TestExitSurvivesAnUnwritableRecord(t *testing.T) {
	s := spec(t, `touch ready; while [ ! -e go ]; do sleep 0.05; done`)
	proc := start(t, New(Config{}), s)
	waitFor(t, "attempt running", func() bool { _, err := os.Stat(filepath.Join(s.Dirs.Work, "ready")); return err == nil })
	// The record's name now holds a folder: no record can be written there.
	rec := exitPath(s.Dirs.Root)
	os.Remove(rec)
	if err := os.MkdirAll(filepath.Join(rec, "x"), 0o700); err != nil {
		t.Fatal(err)
	}
	os.WriteFile(filepath.Join(s.Dirs.Work, "go"), nil, 0o600)
	if e := waitExitOf(t, proc); e.Code != 0 || e.Signaled || e.Cause != nil {
		t.Fatalf("exit %+v", e)
	}
}

type exitedFixtureGroup struct{ group }

func (exitedFixtureGroup) kill() error             { return nil }
func (exitedFixtureGroup) oomKilled() (bool, bool) { return false, false }
func (exitedFixtureGroup) peak() uint64            { return 0 }
func (exitedFixtureGroup) close()                  {}

func TestSupervisorCanWriteExitBeforeItsWaitReturns(t *testing.T) {
	root := t.TempDir()
	synctest.Test(t, func(t *testing.T) {
		p := newProcess(nil, &plan{Dirs: contract.AttemptDirs{Root: root}}, exitedFixtureGroup{}, 0, "")
		exits, supervisor := net.Pipe()
		defer exits.Close()
		defer supervisor.Close()
		p.exits = exits
		record := exitRecord{Code: 125, Fault: faultCommand, Cause: strings.Repeat("diagnostic ", 2048), At: time.Now()}
		ended := make(chan error, 1)
		go func() {
			err := json.NewEncoder(supervisor).Encode(record)
			supervisor.Close()
			ended <- err
		}()
		// The supervisor cannot exit until its final write finishes.
		go p.watch(func() error { return <-ended })
		select {
		case <-p.finished:
			exit := p.exit
			if exit.Code != record.Code || exit.Cause == nil || exit.Cause.Code != faultCommand || exit.Cause.Reason != record.Cause {
				t.Fatal("worker lost the supervisor's exit status")
			}
		case <-time.After(time.Second):
			t.Fatal("worker waited for the supervisor before draining its exit pipe")
		}
	})
}

// A supervisor that can't reserve its exit record runs nothing of the job
// and reports the host's fault.
func TestUnreservableRecordIsTheHostsFault(t *testing.T) {
	s := spec(t, `touch ran`)
	var logs logBuf
	s.Logs = &logs
	if err := os.MkdirAll(filepath.Join(exitPath(s.Dirs.Root), "x"), 0o700); err != nil {
		t.Fatal(err)
	}
	proc, err := New(Config{}).Start(context.Background(), s)
	if err != nil {
		var cause *contract.CauseError
		if !errors.As(err, &cause) || cause.Cause.Class != "host" || cause.Cause.Code != faultSuper {
			t.Fatalf("launch error %v", err)
		}
		return
	}
	e := waitExitOf(t, proc)
	if e.Cause == nil || e.Cause.Class != "host" || e.Cause.Code != faultSuper {
		t.Fatalf("exit %+v cause %+v", e, e.Cause)
	}
	if got := logs.String(); got != "mycelium: "+e.Cause.Code+": is a directory\n" {
		t.Fatalf("supervisor setup log %q", got)
	}
	if _, err := os.Stat(filepath.Join(s.Dirs.Work, "ran")); err == nil {
		t.Fatal("the job ran without a reserved exit record")
	}
}

func TestSlowEnvironmentAttachmentPreservesReadinessAndExit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		exits, supervisor := net.Pipe()
		defer exits.Close()
		go func() {
			defer supervisor.Close()
			time.Sleep(overlaySetupTimeout - time.Second)
			_, _ = io.WriteString(supervisor, attachmentReady)
			time.Sleep(overlaySetupTimeout + time.Second)
			_, _ = io.WriteString(supervisor, "exit record\n")
		}()
		stream, err := waitForEnvironmentAttachment(t.Context(), exits, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer stream.Close()
		exit, err := io.ReadAll(stream)
		if err != nil || string(exit) != "exit record\n" {
			t.Fatalf("lost exit after readiness: %q, %v", exit, err)
		}
	})
}

func TestStalledEnvironmentAttachmentRefusesRoute(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		exits, supervisor := net.Pipe()
		defer exits.Close()
		defer supervisor.Close()
		_, err := waitForEnvironmentAttachment(t.Context(), exits, nil)
		var refusal *contract.CauseError
		if !errors.Is(err, os.ErrDeadlineExceeded) || !errors.As(err, &refusal) || refusal.Cause.Code != "launch_unavailable" {
			t.Fatalf("stalled attachment did not refuse the worker route: %v", err)
		}
	})
}

func TestEnvironmentAttachmentHonorsLaunchCancellation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		exits, supervisor := net.Pipe()
		defer exits.Close()
		defer supervisor.Close()
		ctx, cancel := context.WithCancel(t.Context())
		result := make(chan error, 1)
		go func() {
			_, err := waitForEnvironmentAttachment(ctx, exits, nil)
			result <- err
		}()
		synctest.Wait()
		cancel()
		if err := <-result; !errors.Is(err, context.Canceled) {
			t.Fatalf("attachment did not return the launch cancellation: %v", err)
		}
	})
}

func TestOverlayStartupPreservesSupervisorDiskFull(t *testing.T) {
	for _, diskFull := range []bool{true, false} {
		t.Run(strconv.FormatBool(diskFull), func(t *testing.T) {
			exits, supervisor, err := os.Pipe()
			if err != nil {
				t.Fatal(err)
			}
			defer exits.Close()
			defer supervisor.Close()
			rec := exitRecord{Code: 125, Cause: "reserve the exit record: " + syscall.ENOSPC.Error(), Fault: faultSuper, DiskFull: diskFull}
			if err := json.NewEncoder(supervisor).Encode(rec); err != nil {
				t.Fatal(err)
			}
			_, err = waitForEnvironmentAttachment(t.Context(), exits, nil)
			if err == nil || errors.Is(err, syscall.ENOSPC) != diskFull || errors.Is(err, contract.ErrPublicViewUnavailable) {
				t.Fatalf("overlay setup error %v, want typed ENOSPC %t", err, diskFull)
			}
			var failure *contract.CauseError
			if diskFull && (!errors.As(err, &failure) || failure.Cause.Code != contract.CauseDiskHeadroom || failure.Cause.Class != "host") {
				t.Fatalf("lost the supervisor's disk refusal at overlay setup: %v", err)
			}
			if got := rec.cause(); diskFull != (got.Code == contract.CauseDiskHeadroom) {
				t.Fatalf("adopted supervisor exit: %+v", got)
			}
		})
	}
}

func TestProcessStartErrorDistinguishesCapacityFromUnavailable(t *testing.T) {
	for errno, code := range map[syscall.Errno]string{
		syscall.EAGAIN:  contract.CauseProcessCapacity,
		syscall.EMFILE:  contract.CauseDescriptorCapacity,
		syscall.ENFILE:  contract.CauseDescriptorCapacity,
		syscall.ETXTBSY: contract.CauseSupervisorExecutableBusy,
		syscall.ENOENT:  launchUnavailable,
	} {
		err := processStartError(&os.PathError{Op: "fork/exec", Path: "supervisor", Err: errno})
		var failure *contract.CauseError
		if !errors.As(err, &failure) || failure.Cause.Code != code || !errors.Is(err, errno) {
			t.Fatalf("process start error for %v = %v, want %s and original errno", errno, err, code)
		}
	}
}

func TestSupervisorPipeExhaustionReleasesPartialAllocation(t *testing.T) {
	var opened []*os.File
	openPipe := func() (*os.File, *os.File, error) {
		if len(opened) == 6 {
			return nil, nil, syscall.EMFILE
		}
		r, w, err := os.Pipe()
		if err == nil {
			opened = append(opened, r, w)
		}
		return r, w, err
	}
	cmd := &exec.Cmd{}
	out, hold, exit, diagnostics, err := startSupervisorCommand(cmd, nil, nil, openPipe)
	var failure *contract.CauseError
	if out != nil || hold != nil || exit != nil || diagnostics != nil || cmd.Process != nil || !errors.Is(err, syscall.EMFILE) ||
		!errors.As(err, &failure) || failure.Cause.Code != contract.CauseDescriptorCapacity {
		t.Fatalf("partial pipe allocation was not a pre-start descriptor wait: %v", err)
	}
	if len(opened) != 6 {
		t.Fatalf("opened %d file handles before exhaustion, want 6", len(opened))
	}
	for _, f := range opened {
		if _, err := f.Stat(); !errors.Is(err, os.ErrClosed) {
			f.Close()
			t.Errorf("partially allocated file handle remained open: %v", err)
		}
	}
}

// A host resource refusal must survive the attachment handshake. Treating it
// as an unavailable view would send the worker into another preparation.
func TestOverlayResourcePrecedesViewFailure(t *testing.T) {
	for _, tc := range []struct {
		code string
		err  error
	}{
		{contract.CauseDiskHeadroom, syscall.ENOSPC},
		{contract.CauseMemoryHeadroom, syscall.ENOMEM},
		{contract.CauseLaunchBusy, nil},
	} {
		t.Run(tc.code, func(t *testing.T) {
			exits, supervisor, err := os.Pipe()
			if err != nil {
				t.Fatal(err)
			}
			defer exits.Close()
			defer supervisor.Close()
			rec := exitRecord{Fault: faultOverlay, Resource: tc.code, Cause: "private diagnostic"}
			if err := json.NewEncoder(supervisor).Encode(rec); err != nil {
				t.Fatal(err)
			}
			_, err = waitForEnvironmentAttachment(t.Context(), exits, nil)
			var failure *contract.CauseError
			if !errors.As(err, &failure) || failure.Cause.Code != tc.code || failure.Cause.Class != "host" ||
				strings.Contains(failure.Cause.Reason, rec.Cause) || errors.Is(err, contract.ErrPublicViewUnavailable) {
				t.Fatalf("lost attachment resource: %v", err)
			}
			if tc.err != nil && !errors.Is(err, tc.err) {
				t.Fatalf("lost %v: %v", tc.err, err)
			}
		})
	}
}

func TestEnvironmentAttachmentPreservesEscapedSetupDiagnostic(t *testing.T) {
	exits, supervisor := net.Pipe()
	defer exits.Close()
	defer supervisor.Close()
	// Setup captures up to 1 KiB of stderr. JSON control-character escapes
	// can make the resulting status line several times larger.
	diagnostic := strings.Repeat("\x01", 1024)
	wrote := make(chan error, 1)
	go func() {
		defer supervisor.Close()
		wrote <- json.NewEncoder(supervisor).Encode(exitRecord{Fault: faultCopy, Cause: diagnostic})
	}()
	_, err := waitForEnvironmentAttachment(t.Context(), exits, nil)
	if !errors.Is(err, contract.ErrImageCopyUnavailable) || !strings.Contains(err.Error(), diagnostic) {
		t.Fatalf("lost the copy attachment refusal or its diagnostic: %v", err)
	}
	if err := <-wrote; err != nil {
		t.Fatal(err)
	}
}

// A supervisor killed before it recorded the exit leaves it unknown: the
// host's fault, for the worker that started the tree and for one that
// adopts it, never a failure of the command.
func TestKilledSupervisorLeavesTheExitUnknown(t *testing.T) {
	s := spec(t, `touch ready; while true; do sleep 0.05; done`)
	proc := start(t, New(Config{}), s)
	waitFor(t, "attempt running", func() bool { _, err := os.Stat(filepath.Join(s.Dirs.Work, "ready")); return err == nil })
	syscall.Kill(proc.Custody().Leader, syscall.SIGKILL)
	if e := waitExitOf(t, proc); !lostExit(e) {
		t.Fatalf("exit %+v", e)
	}
	adopted, err := New(Config{}).Adopt(context.Background(), proc.Custody(), nil, 0)
	if err != nil {
		t.Fatal(err)
	}
	if e := waitExitOf(t, adopted); !lostExit(e) {
		t.Fatalf("adopted exit %+v", e)
	}
}

type fullLog struct{}

func (fullLog) Write([]byte) (int, error) { return 0, syscall.ENOSPC }

// A worker log that can't be written (its disk full) never stalls the job:
// its output is still drained and its exit reported.
func TestFullLogNeverStallsTheJob(t *testing.T) {
	s := spec(t, `i=0; while [ $i -lt 5000 ]; do echo "line $i of output, more than a pipe holds"; i=$((i+1)); done`)
	s.Logs = fullLog{}
	if e := waitExitOf(t, start(t, New(Config{}), s)); e.Code != 0 || e.Cause != nil {
		t.Fatalf("exit %+v", e)
	}
}

// After an in-place cutover a worker's role folder holds r6.77's
// credentials and state beside v7's, and a co-installed queue keeps its
// token and joining identity next door. No attempt, sandboxed or plain,
// reads any of them, even when a native read root covers them all; a plain
// attempt still reads the worker's own state (its environments live there)
// and a sandboxed one the rest of its read root.
func TestFleetCredentialsUnreadable(t *testing.T) {
	if len(Sandboxes()) == 0 {
		t.Skip("no sandbox tool on this host (bubblewrap, Landlock or Seatbelt)")
	}
	base, _ := filepath.EvalSymlinks(t.TempDir())
	installed := filepath.Join(base, "mycelium")
	stateRoot := filepath.Join(installed, "worker", "v7")
	secrets := map[string]string{
		filepath.Join(installed, "worker", "credentials.json"):              "MYCE_TOKEN=worker-cred-secret",
		filepath.Join(installed, "worker", "joining.json"):                  `{"token":"joining-secret"}`,
		filepath.Join(installed, "worker", "state", "myce.db"):              "legacy-db-secret",
		filepath.Join(installed, "queue", "credentials.json"):               "MYCE_TOKEN=queue-cred-secret",
		filepath.Join(installed, "queue", "v7", "joining", "identity.json"): "identity-key-secret",
		filepath.Join(base, "fleet.env"):                                    "MYCE_TOKEN=fleet-env-secret",
	}
	for path, body := range secrets {
		os.MkdirAll(filepath.Dir(path), 0o700)
		os.WriteFile(path, []byte(body), 0o600)
	}
	tool := filepath.Join(stateRoot, "cache", "environments", "tool.txt")
	os.MkdirAll(filepath.Dir(tool), 0o700)
	os.WriteFile(tool, []byte("tool-ok"), 0o600)
	data := filepath.Join(base, "data.txt")
	os.WriteFile(data, []byte("data-ok"), 0o600)
	r := New(Config{StateRoot: stateRoot, Hide: []string{installed, filepath.Join(base, "fleet.env")}})
	for _, isolation := range []string{"sandboxed", "unsandboxed"} {
		t.Run(isolation, func(t *testing.T) {
			s := spec(t, "")
			root := filepath.Join(stateRoot, "attempts", s.Ref.Job)
			s.Dirs = contract.AttemptDirs{Root: root, Work: filepath.Join(root, "work"), Tmp: filepath.Join(root, "tmp"), Checkpoint: filepath.Join(root, "checkpoint"), Scratch: filepath.Join(root, "scratch")}
			script := ""
			for path := range secrets {
				script += fmt.Sprintf("cat %q; ", path)
			}
			s.Command = []string{"/bin/sh", "-c", script + fmt.Sprintf("cat %q; cat %q; echo; echo done", tool, data)}
			s.ReadRoots = []string{base}
			var logs logBuf
			s.Isolation, s.Logs = isolation, &logs
			e := waitExitOf(t, start(t, r, s))
			out := logs.String()
			if strings.Contains(out, "secret") || !strings.Contains(out, "done") || !strings.Contains(out, "data-ok") || isolation == "unsandboxed" && !strings.Contains(out, "tool-ok") {
				t.Fatalf("exit %+v, output %q", e, out)
			}
		})
	}
}

// The launcher forwards TERM to its detached rank. A second TERM after
// the rank restores its default handler would interrupt the save.
func TestXPUStopLetsLauncherForwardTERM(t *testing.T) {
	s := spec(t, `
exec perl -e 'use POSIX;
    alarm 8;
    my $stopping = 0;
    $SIG{TERM} = sub { $stopping = 1 };
    my $child = fork();
    die "fork: $!" unless defined $child;
    if ($child == 0) {
        POSIX::setsid() >= 0 or die "setsid: $!";
        open F, ">rank-ready"; close F;
        select(undef, undef, undef, 0.01) until $stopping;
        $SIG{TERM} = "DEFAULT";
        select(undef, undef, undef, 1.5);
        open F, ">rank-saved"; close F;
        exit 0;
    }
    select(undef, undef, undef, 0.01) until $stopping;
    # Tear down coordination before signalling the rank.
    select(undef, undef, undef, 0.25);
    kill "TERM", -$child;
    waitpid($child, 0);
    exit(128 + ($? & 127)) if $? & 127;
    exit 7;'
`)
	s.Devices = []contract.Device{{Platform: "xpu", Selector: "0"}}
	p := start(t, New(Config{}), s)
	waitFor(t, "detached rank ready", func() bool {
		_, err := os.Stat(filepath.Join(s.Dirs.Work, "rank-ready"))
		return err == nil
	})
	if err := p.Terminate(); err != nil {
		t.Fatal(err)
	}
	exit := waitExitOf(t, p)
	_, err := os.Stat(filepath.Join(s.Dirs.Work, "rank-saved"))
	if exit.Code == 143 && os.IsNotExist(err) {
		t.Fatal("worker checkpoint interrupted by a second TERM")
	}
	if exit.Code != 7 || err != nil {
		t.Fatalf("cooperative stop exit=%+v, saved=%v", exit, err)
	}
}

func TestXPUTermRetriesWhenGroupSignalWasNotDelivered(t *testing.T) {
	for _, first := range []syscall.Errno{syscall.EINTR, syscall.ESRCH} {
		t.Run(first.Error(), func(t *testing.T) {
			member := launchMember{cmd: &exec.Cmd{Process: &os.Process{Pid: 101}}}
			calls := 0
			send := func(pid int, sig syscall.Signal) error {
				if pid != -101 || sig != syscall.SIGTERM {
					t.Fatalf("signal %v to %d", sig, pid)
				}
				calls++
				if calls == 1 {
					return first
				}
				return nil
			}
			wantErr := error(first)
			if first == syscall.ESRCH {
				wantErr = nil
			}
			if err := member.signalGroup(syscall.SIGTERM, true, send); err != wantErr {
				t.Fatalf("first send = %v, want %v", err, wantErr)
			}
			for range 2 {
				if err := member.signalGroup(syscall.SIGTERM, true, send); err != nil {
					t.Fatal(err)
				}
			}
			if calls != 2 {
				t.Fatalf("delivery attempts = %d, want 2", calls)
			}
		})
	}
}

func TestXPUStopSignalsEachGroupOnce(t *testing.T) {
	for _, mode := range []string{"stop", "repeat", "ordinary exit", "sidecar failure"} {
		t.Run(mode, func(t *testing.T) {
			s := spec(t, `
trap 'echo TERM >> main-signals' TERM
touch main-ready
while [ ! -f finish-main ]; do sleep .02; done
exit 7
`)
			s.Devices = []contract.Device{{Platform: "xpu", Selector: "0"}}
			s.Sidecars = []contract.Sidecar{{Name: "helper", Command: []string{"/bin/sh", "-c", `
trap 'echo TERM >> sidecar-signals' TERM
touch sidecar-ready
while [ ! -f finish-sidecar ]; do sleep .02; done
touch sidecar-exited-cleanly
`}}}
			if mode == "sidecar failure" {
				s.Sidecars = append(s.Sidecars, contract.Sidecar{Name: "fails", Command: []string{"/bin/sh", "-c",
					"while [ ! -f fail-sidecar ]; do sleep .02; done; exit 3"}})
			}
			touch := func(name string) {
				t.Helper()
				if err := os.WriteFile(filepath.Join(s.Dirs.Work, name), nil, 0o600); err != nil {
					t.Fatal(err)
				}
			}
			await := func(name string) {
				t.Helper()
				waitFor(t, name, func() bool {
					_, err := os.Stat(filepath.Join(s.Dirs.Work, name))
					return err == nil
				})
			}
			p := start(t, New(Config{Slice: testSlice()}), s)
			t.Cleanup(func() {
				touch("finish-main")
				touch("finish-sidecar")
			})
			await("main-ready")
			await("sidecar-ready")

			switch mode {
			case "ordinary exit":
			case "sidecar failure":
				touch("fail-sidecar")
				await("main-signals")
				if _, err := os.Stat(filepath.Join(s.Dirs.Work, "sidecar-signals")); !os.IsNotExist(err) {
					t.Fatalf("surviving sidecar signalled before main exited: %v", err)
				}
			default:
				if err := p.Terminate(); err != nil {
					t.Fatal(err)
				}
				await("main-signals") // first TERM saved
				await("sidecar-signals")
				if mode == "repeat" {
					if err := p.Terminate(); err != nil {
						t.Fatal(err)
					}
					time.Sleep(250 * time.Millisecond)
				}
			}
			touch("finish-main")
			await("sidecar-signals")
			hold := 500 * time.Millisecond
			if mode == "stop" {
				hold += sidecarGrace // a TERM-resistant sidecar outlives ordinary escalation
			}
			select {
			case exit := <-p.Done():
				t.Fatalf("sidecar still holds the fake card: premature exit %+v", exit)
			case <-time.After(hold):
			}
			touch("finish-sidecar")
			if exit := waitExitOf(t, p); exit.Code != 7 || exit.Signaled {
				t.Fatalf("exit %+v", exit)
			}
			if _, err := os.Stat(filepath.Join(s.Dirs.Work, "sidecar-exited-cleanly")); err != nil {
				t.Fatalf("sidecar did not exit voluntarily: %v", err)
			}
			if data, err := os.ReadFile(filepath.Join(s.Dirs.Work, "sidecar-signals")); err != nil || string(data) != "TERM\n" {
				t.Errorf("sidecar signals = %q, %v; want one TERM", data, err)
			}
			data, err := os.ReadFile(filepath.Join(s.Dirs.Work, "main-signals"))
			if mode == "ordinary exit" {
				if !os.IsNotExist(err) {
					t.Errorf("main signals = %q, %v; want none", data, err)
				}
			} else if err != nil || string(data) != "TERM\n" {
				t.Errorf("main signals = %q, %v; want one TERM", data, err)
			}
		})
	}
}

// Sidecars start first, are ready before main, share their ports through the
// environment, and stop after main. The command's start is when main began,
// after the sidecar was ready, not when the tree did (round-9 B5).
func TestSidecarReadiness(t *testing.T) {
	var logs logBuf
	s := spec(t, `test -n "$MYCE_SIDECAR_WEB_PORT" && curl -sf "$MYCE_SIDECAR_WEB_URL/x" && echo " main-ok"`)
	zero := 0
	self, _ := os.Executable()
	const delay = 700 * time.Millisecond
	s.Sidecars = []contract.Sidecar{{Name: "web", Command: []string{self}, Env: map[string]string{"RUNTIME_TEST_ROLE": "serve", "RUNTIME_TEST_DELAY": delay.String()},
		Port: &zero, Readiness: &contract.Readiness{Path: "/", Timeout: "10s"}}}
	s.Logs = &logs
	before := time.Now()
	p := start(t, New(Config{}), s)
	if _, ok := p.Started(); ok {
		t.Fatal("the command counted as started before its sidecar was ready")
	}
	e := waitExitOf(t, p)
	if e.Code != 0 || !strings.Contains(logs.String(), "ok main-ok") {
		t.Fatalf("exit %+v, output %q", e, logs.String())
	}
	at, ok := p.Started()
	if !ok || at.Before(before.Add(delay)) {
		t.Fatalf("command start %v (recorded %v), sidecar ready after %v", at, ok, before.Add(delay))
	}
	if e.MainAt.IsZero() || e.MainAt.Before(at) || e.MainAt.After(e.At) {
		t.Fatalf("command exit %v falls outside start %v and supervisor exit %v", e.MainAt, at, e.At)
	}
}

func TestSidecarReadinessFailureWithoutLogs(t *testing.T) {
	for _, tc := range []struct{ command, timeout, detail string }{
		{"exit 1", "10s", "sidecar_exited_before_ready"},
		{"sleep 30", "500ms", "sidecar_readiness_timeout"},
	} {
		t.Run(tc.detail, func(t *testing.T) {
			s := spec(t, "exit 0")
			zero := 0
			s.Sidecars = []contract.Sidecar{{Name: "bad", Command: []string{"/bin/sh", "-c", tc.command}, Port: &zero, Readiness: &contract.Readiness{Path: "/", Timeout: tc.timeout}}}
			e := waitExitOf(t, start(t, New(Config{}), s))
			if e.Code != 125 || e.Cause == nil || e.Cause.Code != faultSidecar || e.Cause.DetailCode != tc.detail || !strings.HasPrefix(e.Cause.Reason, "sidecar bad ") {
				t.Fatalf("exit %+v cause %+v", e, e.Cause)
			}
			if !e.MainAt.IsZero() {
				t.Fatalf("reported a command exit when its sidecar failed before start: %v", e.MainAt)
			}
		})
	}
}

func TestSidecarExitWhileAnotherStartsKeepsMainFromStarting(t *testing.T) {
	s := spec(t, "exit 0")
	pidFile := filepath.Join(s.Dirs.Work, "early.pid")
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		pids := readPids(t, pidFile)
		if len(pids) != 1 {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		if live, err := sameProcess(pids[0], ""); err != nil || live {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(server.Close)
	port := server.Listener.Addr().(*net.TCPAddr).Port
	s.Sidecars = []contract.Sidecar{
		{Name: "early", Command: []string{"/bin/sh", "-c", "echo $$ > early.pid; exit 1"}},
		{Name: "late", Command: []string{"/bin/sleep", "30"}, Port: &port, Readiness: &contract.Readiness{Path: "/", Timeout: "5s"}},
	}
	p := start(t, New(Config{}), s)
	exit := waitExitOf(t, p)
	if _, started := p.Started(); started {
		t.Fatal("main started after the first sidecar exited")
	}
	if exit.Code != 125 || exit.Cause == nil || exit.Cause.Code != faultSidecar || !strings.Contains(exit.Cause.Reason, "sidecar early exited") {
		t.Fatalf("exit %+v, cause %+v", exit, exit.Cause)
	}
}

type readinessTransport func(*http.Request) (*http.Response, error)

func (rt readinessTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	return rt(r)
}

func readinessClient(status func() int) *http.Client {
	return &http.Client{Transport: readinessTransport(func(*http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: status(), Body: http.NoBody}, nil
	})}
}

func TestSidecarSlowReadinessResponse(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var requests atomic.Int32
		client := &http.Client{Transport: readinessTransport(func(req *http.Request) (*http.Response, error) {
			status := http.StatusServiceUnavailable
			if requests.Add(1) == 1 {
				select {
				case <-time.After(1100 * time.Millisecond):
					status = http.StatusNoContent
				case <-req.Context().Done():
					return nil, req.Context().Err()
				}
			}
			return &http.Response{StatusCode: status, Body: http.NoBody}, nil
		})}
		m := member{Name: "web", Ready: "http://sidecar.test", ReadyTimeout: 4 * time.Second}
		if _, cause := awaitReady(client, m, noWait, nil, nil, nil); cause != "" {
			t.Fatal(cause)
		}
	})
}

func noWait() time.Duration { return 0 }

// A sidecar that outranked work kept from a processor gets its time all the
// same; one that had the processors does not.
func TestSidecarReadinessLeavesOutWaitingForAProcessor(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		began := time.Now()
		client := readinessClient(func() int {
			if time.Since(began) < 400*time.Millisecond {
				return http.StatusServiceUnavailable
			}
			return http.StatusNoContent
		})
		m := member{Name: "web", Ready: "http://sidecar.test", ReadyTimeout: 100 * time.Millisecond}
		if detail, _ := awaitReady(client, m, noWait, nil, nil, nil); detail != "sidecar_readiness_timeout" {
			t.Fatalf("not ready in time, but got %q", detail)
		}
		if _, cause := awaitReady(client, m, func() time.Duration { return time.Since(began) }, nil, nil, nil); cause != "" {
			t.Fatal(cause)
		}
	})
}

func TestSidecarStopCancelsReadinessRequest(t *testing.T) {
	started, canceled := make(chan struct{}), make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		close(started)
		<-r.Context().Done()
		close(canceled)
	}))
	defer server.Close()
	terms := make(chan struct{})
	result := make(chan string, 1)
	go func() {
		_, cause := awaitReady(server.Client(), member{Name: "web", Ready: server.URL, ReadyTimeout: 4 * time.Second}, noWait, nil, nil, terms)
		result <- cause
	}()
	<-started
	close(terms)
	select {
	case <-canceled:
	case <-time.After(3 * time.Second):
		t.Fatal("stopping the attempt did not cancel its readiness request")
	}
	if cause := <-result; cause != "attempt stopped before its sidecars were ready" {
		t.Fatal(cause)
	}
}

func TestSidecarEvalReceipt(t *testing.T) {
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	server, err := os.ReadFile(exe)
	if err != nil {
		t.Fatal(err)
	}
	shard := []byte("verified input")
	for _, mode := range []string{"ready", "measure", "changed input", "main failed to start"} {
		t.Run(mode, func(t *testing.T) {
			s := spec(t, "exit 0")
			s.Isolation, s.Network = "sandboxed", true
			s.Eval = &contract.EvalInputs{Files: contract.FileManifest{
				"part": {SHA256: fmt.Sprintf("%x", sha256.Sum256(shard)), SizeBytes: int64(len(shard))},
			}}
			zero := 0
			s.Sidecars = []contract.Sidecar{{Name: "web", Command: []string{"bin/server", "--port", "{port}"},
				Env: map[string]string{"RUNTIME_TEST_ROLE": "serve"}, Port: &zero,
				Readiness: &contract.Readiness{Path: "/", Timeout: "10s"}}}
			if err := os.MkdirAll(filepath.Join(s.Dirs.Work, "bin"), 0700); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(s.Dirs.Work, "bin/server"), server, 0700); err != nil {
				t.Fatal(err)
			}
			input := shard
			if mode == "changed input" {
				input = []byte("tampered input")
			}
			if err := os.WriteFile(filepath.Join(s.Dirs.Work, "part"), input, 0600); err != nil {
				t.Fatal(err)
			}
			if mode == "main failed to start" {
				s.Command = []string{"./absent"}
			}
			var barrier *net.TCPListener
			if mode == "measure" {
				s.Sidecars[0].Env["RUNTIME_TEST_TRANSIENT"] = "1"
			}
			if mode == "ready" || mode == "measure" {
				barrier, err = net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
				if err != nil {
					t.Fatal(err)
				}
				defer barrier.Close()
				s.Command = append(s.Command, "--myce-eval-barrier="+strconv.Itoa(barrier.Addr().(*net.TCPAddr).Port))
			}
			proc := start(t, New(Config{StateRoot: s.Dirs.Root}), s)
			var release int64
			if barrier != nil {
				conn, err := barrier.Accept()
				if err != nil {
					t.Fatal(err)
				}
				defer conn.Close()
				var b [1]byte
				if _, err = io.ReadFull(conn, b[:]); err != nil || b[0] != 'G' {
					t.Fatalf("gate: %v %v", b, err)
				}
				release = time.Now().UnixMicro()
				if mode == "measure" {
					_, err = conn.Write([]byte("M"))
				} else {
					_, err = conn.Write([]byte("1"))
				}
				if err != nil {
					t.Fatal(err)
				}
				if mode == "measure" {
					if _, err := io.ReadFull(conn, b[:]); err != nil || b[0] != 'M' {
						t.Fatalf("missing measurement acknowledgement: %v, %v", b, err)
					}
					var resident uint64
					if err := binary.Read(conn, binary.BigEndian, &resident); err != nil || resident < 32<<20 || resident > 1<<40 {
						t.Fatalf("missing transient sidecar RSS in bytes: %d, %v", resident, err)
					}
				}
			}
			exit := waitExitOf(t, proc)
			if (exit.Code == 0) != (mode != "main failed to start") {
				t.Fatalf("unexpected exit %+v", exit)
			}
			data, err := os.ReadFile(evalPath(s.Dirs.Root))
			if barrier == nil {
				if !errors.Is(err, os.ErrNotExist) {
					t.Fatalf("unexpected receipt %s (%v)", data, err)
				}
				return
			}
			var got evalReceipt
			if err != nil || json.Unmarshal(data, &got) != nil || !proc.Custody().Eval ||
				got.ExecUS < release || got.ReadyUS <= got.ExecUS ||
				got.Ref != s.Ref || got.Leader != proc.Custody().Leader || got.Files["part"] != s.Eval.Files["part"] ||
				got.Binary != fmt.Sprintf("%x", sha256.Sum256(server)) || got.Port <= 0 ||
				!slices.Equal(got.Argv, []string{"bin/server", "--port", strconv.Itoa(got.Port)}) {
				t.Fatalf("wrong receipt %s (%v)", data, err)
			}
		})
	}
}

func TestMemoryCapKillsAsOOM(t *testing.T) {
	s := spec(t, `perl -e '$x = "a" x (64*1024*1024); sleep 30'`)
	s.MemoryLimit = 16 << 20
	e := waitExitOf(t, start(t, New(Config{}), s))
	if !e.OOM || !e.MemoryLimitHit || e.RAMPeak <= s.MemoryLimit {
		t.Fatalf("exit %+v", e)
	}
}

// The job environment never carries the fleet secrets; devices bind in the
// job's own view.
func TestPlanEnvironment(t *testing.T) {
	cuda := []contract.Device{{ID: "cuda:1", Platform: "cuda", Selector: "1"}, {ID: "cuda:3", Platform: "cuda", Selector: "3"}}
	xpu := []contract.Device{{ID: "xpu:1", Platform: "xpu", Selector: "1"}}
	cases := []struct {
		name     string
		env      map[string]string
		devices  []contract.Device
		renumber bool
		want     map[string]string
		absent   []string
	}{
		{"secrets removed", map[string]string{"MYCE_TOKEN": "t", "MYCE_QUEUE": "q", "MYCE_JOINING_FILE": "j", "KEEP": "1"}, nil, false,
			map[string]string{"KEEP": "1", "CUDA_VISIBLE_DEVICES": ""}, []string{"MYCE_TOKEN", "MYCE_QUEUE", "MYCE_JOINING_FILE"}},
		{"cuda host ordinals", nil, cuda, false, map[string]string{"CUDA_VISIBLE_DEVICES": "1,3", "CUDA_DEVICE_ORDER": "PCI_BUS_ID"}, []string{"ZE_AFFINITY_MASK"}},
		{"cuda device-node view", nil, cuda, true, map[string]string{"CUDA_VISIBLE_DEVICES": "0,1"}, nil},
		{"xpu selector", nil, xpu, false, map[string]string{"ZE_AFFINITY_MASK": "1", "CUDA_VISIBLE_DEVICES": ""}, nil},
		{"tmpdir kept when set", map[string]string{"TMPDIR": "/elsewhere"}, nil, false, map[string]string{"TMPDIR": "/elsewhere"}, nil},
		{"run.env cannot override device binding", map[string]string{"CUDA_VISIBLE_DEVICES": "0,1,2,3"}, cuda[:1], false, map[string]string{"CUDA_VISIBLE_DEVICES": "1"}, nil},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			s := spec(t, "true")
			s.Env, s.Devices = c.env, c.devices
			p, err := buildPlan(s, Config{}, "/bin/true", func(bool) bool { return c.renumber }, nil)
			if err != nil {
				t.Fatal(err)
			}
			got := map[string]string{}
			for _, kv := range p.main().Env {
				k, v, _ := strings.Cut(kv, "=")
				got[k] = v
			}
			for k, v := range c.want {
				if got[k] != v {
					t.Errorf("%s=%q, want %q", k, got[k], v)
				}
			}
			for _, k := range c.absent {
				if _, ok := got[k]; ok {
					t.Errorf("%s present", k)
				}
			}
		})
	}
}

func TestSidecarPlanExpansion(t *testing.T) {
	s := spec(t, "true")
	port := 4567
	s.Env = map[string]string{"HELPER": "{sidecars.vllm.url}/v1", "MYCE_TOKEN": "t"}
	s.Sidecars = []contract.Sidecar{{Name: "vllm", Command: []string{"serve", "--port", "{port}"}, Env: map[string]string{"MYCE_TOKEN": "t2"}, Port: &port}}
	p, err := buildPlan(s, Config{}, "/bin/true", func(bool) bool { return false }, nil)
	if err != nil {
		t.Fatal(err)
	}
	side, main := p.Members[0], p.main()
	if !slices.Equal(side.Argv, []string{"serve", "--port", "4567"}) {
		t.Fatal(side.Argv)
	}
	for _, want := range []string{"HELPER=http://127.0.0.1:4567/v1", "MYCE_SIDECAR_VLLM_PORT=4567", "MYCE_SIDECAR_VLLM_URL=http://127.0.0.1:4567"} {
		if !slices.Contains(main.Env, want) {
			t.Errorf("main env lacks %s", want)
		}
	}
	if !slices.Contains(side.Env, "MYCE_SIDECAR_PORT=4567") {
		t.Error("sidecar lacks its own port")
	}
	for _, env := range [][]string{side.Env, main.Env} {
		if slices.ContainsFunc(env, func(kv string) bool { return strings.HasPrefix(kv, "MYCE_TOKEN=") }) {
			t.Error("token reached a member")
		}
	}
}

func TestHideTargetsAndExclusion(t *testing.T) {
	root, _ := filepath.EvalSymlinks(t.TempDir())
	secret := filepath.Join(root, "etc", "myce")
	os.MkdirAll(secret, 0o700)
	os.WriteFile(filepath.Join(secret, "token"), nil, 0o600)
	os.MkdirAll(filepath.Join(root, "etc", "ssl"), 0o700)
	os.MkdirAll(filepath.Join(root, "usr"), 0o700)
	token := filepath.Join(secret, "token")
	if got := hideTargets([]string{secret}, []string{filepath.Join(root, "work")}); !slices.Equal(got, []string{secret}) {
		t.Fatalf("hide %v", got)
	}
	// A kept folder inside a hidden one hides its siblings, not it.
	os.MkdirAll(filepath.Join(secret, "attempt"), 0o700)
	if got := hideTargets([]string{secret}, []string{filepath.Join(secret, "attempt")}); !slices.Equal(got, []string{token}) {
		t.Fatalf("hide %v", got)
	}
	got := excludeHidden([]string{root}, []string{secret})
	want := []string{filepath.Join(root, "etc", "ssl"), filepath.Join(root, "usr")}
	if !slices.Equal(got, want) {
		t.Fatalf("grants %v, want %v", got, want)
	}
	// A grant inside a hidden folder is dropped.
	if got := excludeHidden([]string{filepath.Join(secret, "attempt"), filepath.Join(root, "usr")}, []string{secret}); !slices.Equal(got, []string{filepath.Join(root, "usr")}) {
		t.Fatalf("grants %v", got)
	}
	// A credential inside a read grant stays hidden: the plan's hide set
	// keeps it, and only the attempt's own paths are exempt.
	stateRoot := filepath.Join(root, "state")
	stateCredential := filepath.Join(stateRoot, "worker", "credential")
	dirs := contract.AttemptDirs{Root: filepath.Join(stateRoot, "a"), Work: filepath.Join(stateRoot, "a", "work")}
	p, err := buildPlan(contract.ProcessSpec{Command: []string{"true"}, Dirs: dirs, Isolation: "sandboxed", ReadRoots: []string{root}},
		Config{StateRoot: stateRoot, Hide: []string{token}, Credentials: []string{stateCredential}}, "/bin/true", func(bool) bool { return false }, nil)
	if err != nil || !slices.Equal(p.Policy.Hide, []string{token, stateCredential}) {
		t.Fatalf("hide %v, %v", p.Policy.Hide, err)
	}
}

type refusedSupervisorSpool struct{}

func (refusedSupervisorSpool) Write([]byte) (int, error) { return 0, syscall.ENOSPC }

func TestSupervisorReportsFailedSpoolWithoutDroppingLiveOutput(t *testing.T) {
	var live, diagnostics bytes.Buffer
	payload := strings.Repeat("job output\n", 10_000)
	relaySupervisorOutput(strings.NewReader(payload), refusedSupervisorSpool{}, &live, &diagnostics)
	if live.String() != payload {
		t.Fatalf("relayed %d of %d bytes", live.Len(), len(payload))
	}
	if n := strings.Count(diagnostics.String(), "could not write the attempt log"); n != 1 {
		t.Fatalf("expected one log failure diagnostic, got %q", &diagnostics)
	}
}

func TestSupervisorReportsEarlyExitAfterDiagnosticReaderCloses(t *testing.T) {
	cmd := exec.CommandContext(t.Context(), os.Args[0], childArg, "supervise", filepath.Join(t.TempDir(), "plan"))
	out, hold, exit, diagnostics, err := startSupervisorCommand(cmd, nil, nil, os.Pipe)
	if err != nil {
		t.Fatal(err)
	}
	defer out.Close()
	defer exit.Close()

	// Trace an interrupted start, before the worker grants permission to run.
	diagnostics.Close()
	hold.Close()
	err = cmd.Wait()
	var ended *exec.ExitError
	if !errors.As(err, &ended) || ended.ExitCode() != 125 {
		t.Errorf("supervisor exit = %v, want the recorded host fault", err)
	}
	var record exitRecord
	if err := json.NewDecoder(exit).Decode(&record); err != nil || record.Fault != faultSuper || record.At.IsZero() {
		t.Errorf("early exit receipt = %+v, %v", record, err)
	}
}

func TestWorkerSurvivesClosedSupervisorDiagnosticSink(t *testing.T) {
	reader, writer, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	reader.Close()
	defer writer.Close()
	cmd := exec.CommandContext(t.Context(), os.Args[0])
	cmd.Env = append(os.Environ(), "RUNTIME_TEST_ROLE=relay-supervisor-diagnostics")
	cmd.Stdin = strings.NewReader("mycelium runtime: could not write the attempt log\n")
	cmd.Stderr = writer
	if err := cmd.Run(); err != nil {
		t.Fatalf("worker exited while relaying a diagnostic: %v", err)
	}
}

func TestSidecarFailureStopsMainAfterGrace(t *testing.T) {
	for _, tc := range []struct {
		name        string
		cooperative bool
		eof         bool
		termFirst   bool
	}{
		{name: "ordinary"},
		{name: "intel", cooperative: true},
		{name: "intel EOF", cooperative: true, eof: true},
		{name: "intel EOF after TERM", cooperative: true, eof: true, termFirst: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			dir := t.TempDir()
			makeFile := func(name string) error {
				return os.WriteFile(filepath.Join(dir, name), nil, 0600)
			}
			hasFile := func(name string) bool {
				_, err := os.Stat(filepath.Join(dir, name))
				return err == nil
			}
			p := plan{Members: []member{
				{Name: "early", Dir: dir, Env: []string{"PATH=/usr/bin:/bin"}, Argv: []string{"/bin/sh", "-c",
					`trap 'echo TERM >> sidecar-term' TERM; touch sidecar-ready
while [ ! -f fail ] && [ ! -f finish ]; do sleep .02; done; exit 1`}},
				{Dir: dir, Env: []string{"PATH=/usr/bin:/bin"}, Argv: []string{"/bin/sh", "-c",
					`trap 'echo TERM >> term' TERM; touch ready; while [ ! -f finish ]; do sleep .02; done`}},
			}}
			// Exercise the launcher's real Intel policy without opening a card.
			if tc.cooperative {
				p.Devices = []contract.Device{{Platform: "xpu"}}
			}
			body, err := json.Marshal(p)
			if err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(planPath(dir), body, 0600); err != nil {
				t.Fatal(err)
			}
			self, err := os.Executable()
			if err != nil {
				t.Fatal(err)
			}
			result, err := os.CreateTemp(dir, "status")
			if err != nil {
				t.Fatal(err)
			}
			defer result.Close()
			cmd := exec.Command(self, childArg, "launch", planPath(dir))
			cmd.ExtraFiles = []*os.File{result}
			input, err := cmd.StdinPipe()
			if err != nil {
				t.Fatal(err)
			}
			if err := cmd.Start(); err != nil {
				input.Close()
				t.Fatal(err)
			}
			ended := make(chan struct{})
			go func() {
				_ = cmd.Wait() // a sidecar failure gives a nonzero exit
				close(ended)
			}()
			t.Cleanup(func() {
				_ = makeFile("finish")
				_ = input.Close()
				<-ended
			})
			waitFor(t, "main installs its TERM trap", func() bool { return hasFile("ready") })
			waitFor(t, "sidecar installs its TERM trap", func() bool { return hasFile("sidecar-ready") })
			failedAt := time.Now()
			if tc.eof {
				awaitSignals := func() {
					waitFor(t, "both groups receive TERM", func() bool { return hasFile("term") && hasFile("sidecar-term") })
				}
				if tc.termFirst {
					if _, err := io.WriteString(input, "term\n"); err != nil {
						t.Fatal(err)
					}
					awaitSignals()
				}
				if err := input.Close(); err != nil {
					t.Fatal(err)
				}
				awaitSignals()
			} else {
				if err := makeFile("fail"); err != nil {
					t.Fatal(err)
				}
				waitFor(t, "sidecar failure sends TERM", func() bool { return hasFile("term") })
			}
			if tc.cooperative {
				hold := sidecarGrace + 500*time.Millisecond
				if tc.eof {
					hold = 250 * time.Millisecond
				}
				select {
				case <-ended:
					t.Fatal("Intel launcher ended while its main command was still running")
				case <-time.After(hold):
				}
				if err := makeFile("finish"); err != nil {
					t.Fatal(err)
				}
			}
			select {
			case <-ended:
			case <-time.After(2 * sidecarGrace):
				t.Fatal("sidecar failure left the launcher waiting for main")
			}
			if _, err := result.Seek(0, io.SeekStart); err != nil {
				t.Fatal(err)
			}
			var started, exit launchStatus
			dec := json.NewDecoder(result)
			if err := errors.Join(dec.Decode(&started), dec.Decode(&exit)); err != nil {
				t.Fatal(err)
			}
			if tc.eof {
				if started.Started == nil || exit.Detail != "supervisor_gone" || exit.Code != 125 || exit.Signaled {
					t.Fatalf("unexpected supervisor EOF status: %+v", exit)
				}
				for _, name := range []string{"term", "sidecar-term"} {
					if got, err := os.ReadFile(filepath.Join(dir, name)); err != nil || string(got) != "TERM\n" {
						t.Errorf("%s = %q, %v; want one TERM", name, got, err)
					}
				}
				return
			}
			if started.Started == nil || exit.Fault != faultSidecar || !strings.Contains(exit.Cause, "sidecar early exited") {
				t.Fatalf("sidecar failure lost: %+v", exit)
			}
			if tc.cooperative {
				if exit.Signaled || exit.Code != 125 {
					t.Fatalf("Intel launcher did not let its main command exit: %+v", exit)
				}
			} else if !exit.Signaled || exit.Code != 128+int(syscall.SIGKILL) || time.Since(failedAt) < sidecarGrace {
				t.Fatalf("ordinary launcher did not give its main command the grace before SIGKILL: %+v", exit)
			}
		})
	}
}
