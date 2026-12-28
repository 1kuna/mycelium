package runtime

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/Microsoft/go-winio"
	"golang.org/x/sys/windows"

	"mycelium/v7/contract"
	"mycelium/v7/localfs"
	"mycelium/v7/winaccount"
)

func TestWindowsProcessStartErrorDistinguishesCapacityFromUnavailable(t *testing.T) {
	for errno, code := range map[error]string{
		windows.ERROR_MAX_THRDS_REACHED:   contract.CauseProcessCapacity,
		windows.ERROR_NO_SYSTEM_RESOURCES: contract.CauseProcessCapacity,
		windows.ERROR_TOO_MANY_OPEN_FILES: contract.CauseDescriptorCapacity,
		windows.ERROR_SHARING_VIOLATION:   contract.CauseSupervisorExecutableBusy,
		windows.ERROR_LOGON_FAILURE:       launchUnavailable,
	} {
		err := processStartError(fmt.Errorf("start launcher: %w", errno))
		var failure *contract.CauseError
		if !errors.As(err, &failure) || failure.Cause.Code != code || !errors.Is(err, errno) {
			t.Fatalf("process start error for %v = %v, want %s and original errno", errno, err, code)
		}
	}
}

func TestWindowsLaunchStatus(t *testing.T) {
	for _, tc := range []struct {
		name         string
		refuse       bool
		legacyWorker bool
	}{
		{name: "native startup refusal", refuse: true},
		{name: "command imitates the refusal"},
		{name: "previous worker", legacyWorker: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var logs bytes.Buffer
			cmd := exec.Command("cmd.exe", "/d", "/c", "echo memory_headroom & exit /b 1")
			cmd.Stdout, cmd.Stderr = &logs, &logs
			var status *os.File
			var writer windows.Handle
			if !tc.legacyWorker {
				var err error
				status, writer, err = launchStatusPipe(windows.CurrentProcess())
				if err != nil {
					t.Fatal(err)
				}
			}
			start := (*exec.Cmd).Start
			if tc.refuse {
				start = func(*exec.Cmd) error {
					return &os.PathError{Op: "start", Path: "fixture", Err: windows.ERROR_NOT_ENOUGH_MEMORY}
				}
			}
			if exit := runWindowsCommand(cmd, writer, start); exit != 1 {
				t.Fatalf("exit %d, logs %s", exit, &logs)
			}
			var cause *contract.Cause
			if status != nil {
				cause = windowsStartCause(status)
			}
			if tc.refuse {
				if cause == nil || cause.Operation != "launch" || cause.Class != "host" || cause.Code != contract.CauseMemoryHeadroom {
					t.Fatalf("lost startup refusal: %+v, logs %s", cause, &logs)
				}
			} else if cause != nil || !strings.Contains(logs.String(), contract.CauseMemoryHeadroom) {
				t.Fatalf("command forged a refusal: %+v, logs %s", cause, &logs)
			}
		})
	}
	t.Run("previous launcher", func(t *testing.T) {
		status, writer, err := launchStatusPipe(windows.CurrentProcess())
		if err != nil {
			t.Fatal(err)
		}
		windows.CloseHandle(writer)
		if cause := windowsStartCause(status); cause != nil {
			t.Fatalf("empty status changed the command exit: %+v", cause)
		}
	})
}

func TestWindowsLaunchWaitsForConnection(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	process, err := windows.OpenProcess(windows.SYNCHRONIZE, false, uint32(os.Getpid()))
	if err != nil {
		t.Fatal(err)
	}
	defer windows.CloseHandle(process)

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	sent := make(chan error, 1)
	go func() {
		conn, err := (&net.Dialer{}).DialContext(ctx, "tcp", listener.Addr().String())
		if err != nil {
			cancel()
			sent <- err
			return
		}
		defer conn.Close()
		var launch windowsLaunch
		err = json.NewDecoder(conn).Decode(&launch)
		if err == nil && launch.Dir != "fixture" {
			err = fmt.Errorf("unexpected launch request: %+v", launch)
		}
		if err == nil {
			_, err = conn.Write(append([]byte{windowsLaunchAccepted}, "job output"...))
		}
		sent <- err
	}()
	conn, err := sendWindowsLaunch(ctx, process, listener, windowsLaunch{Dir: "fixture"}, windowsBootstrapTimeout, nil)
	if err != nil {
		t.Fatalf("send to delayed launcher: %v", err)
	}
	defer conn.Close()
	if output, err := io.ReadAll(conn); err != nil || string(output) != "job output" {
		t.Fatalf("acknowledgement changed the job output: %q, %v", output, err)
	}
	if err := <-sent; err != nil {
		t.Fatal(err)
	}
}

func TestWindowsBootstrapRefusesStalledPipe(t *testing.T) {
	const timeout = time.Second
	test := func(t *testing.T, want string, run func(context.Context) error) {
		t.Helper()
		t.Parallel()
		ctx, cancel := context.WithTimeout(t.Context(), 5*timeout)
		defer cancel()
		err := run(ctx)
		if ctx.Err() != nil {
			t.Fatalf("the test watchdog ended the stall: %v", err)
		}
		var refusal *contract.CauseError
		if !errors.As(err, &refusal) || refusal.Err != nil || refusal.Cause.Code != launchUnavailable || refusal.Cause.Reason != want {
			t.Fatalf("expected a route refusal for the stalled launcher: %v", err)
		}
	}
	t.Run("connect", func(t *testing.T) {
		test(t, "the Windows launcher did not open its pipe", func(ctx context.Context) error {
			listener, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			defer listener.Close()
			process, err := windows.OpenProcess(windows.SYNCHRONIZE, false, uint32(os.Getpid()))
			if err != nil {
				t.Fatal(err)
			}
			defer windows.CloseHandle(process)
			conn, err := sendWindowsLaunch(ctx, process, listener, windowsLaunch{}, timeout, func() error {
				t.Error("recorded custody before the launcher connected")
				return nil
			})
			if conn != nil {
				conn.Close()
			}
			return err
		})
	})
	t.Run("write", func(t *testing.T) {
		test(t, "the Windows launcher did not acknowledge the launch request", func(ctx context.Context) error {
			worker, launcher := net.Pipe()
			defer worker.Close()
			defer launcher.Close()
			return confirmWindowsLaunch(ctx, worker, windowsLaunch{Dir: "fixture"}, timeout)
		})
	})
	t.Run("buffered write without acknowledgement", func(t *testing.T) {
		test(t, "the Windows launcher did not acknowledge the launch request", func(ctx context.Context) error {
			name := `\\.\pipe\Mycelium.Test.` + rand.Text()
			listener, err := winio.ListenPipe(name, &winio.PipeConfig{OutputBufferSize: 4096})
			if err != nil {
				t.Fatal(err)
			}
			defer listener.Close()
			var launcher net.Conn
			var dialErr error
			dialed := make(chan struct{})
			go func() {
				defer close(dialed)
				launcher, dialErr = winio.DialPipeContext(ctx, name)
				if dialErr != nil {
					listener.Close()
				}
			}()
			worker, err := listener.Accept()
			<-dialed
			if launcher != nil {
				defer launcher.Close()
			}
			if err != nil {
				t.Fatal(errors.Join(err, dialErr))
			}
			defer worker.Close()
			pipe := &observedLaunchWrite{Conn: worker}
			err = confirmWindowsLaunch(ctx, pipe, windowsLaunch{Dir: "fixture"}, timeout)
			if !pipe.written || !pipe.read {
				t.Fatal("the fixture must complete the buffered write and wait for an acknowledgement")
			}
			return err
		})
	})
}

type observedLaunchWrite struct {
	net.Conn
	written bool
	read    bool
}

func (c *observedLaunchWrite) Write(data []byte) (int, error) {
	n, err := c.Conn.Write(data)
	c.written = err == nil && n == len(data)
	return n, err
}

func (c *observedLaunchWrite) Read(data []byte) (int, error) {
	c.read = true
	return c.Conn.Read(data)
}

func TestWindowsLaunchReportsEarlyExit(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	launcher := exec.Command("cmd.exe", "/d", "/c", "exit /b 23")
	if err := launcher.Start(); err != nil {
		t.Fatal(err)
	}
	defer launcher.Wait()
	process, err := windows.OpenProcess(windows.SYNCHRONIZE|windows.PROCESS_QUERY_LIMITED_INFORMATION, false, uint32(launcher.Process.Pid))
	if err != nil {
		t.Fatal(err)
	}
	defer windows.CloseHandle(process)
	conn, err := sendWindowsLaunch(t.Context(), process, listener, windowsLaunch{}, windowsBootstrapTimeout, func() error {
		t.Error("recorded custody before the launcher connected")
		return nil
	})
	if conn != nil {
		conn.Close()
	}
	if err == nil || !strings.Contains(err.Error(), "Windows launcher exited with code 23 before opening its pipe") {
		t.Fatalf("missing launcher exit evidence: %v", err)
	}
}

func TestWindowsAttempt(t *testing.T) {
	t.Run("custody", func(t *testing.T) { testWindowsAttempt(t, "explicit") })
	t.Run("toolchain-child", func(t *testing.T) { testWindowsAttempt(t, "default") })
}

func testWindowsAttempt(t *testing.T, streams string) {
	t.Helper()
	root := t.TempDir()
	credentials := filepath.Join(root, "credentials")
	if err := os.Mkdir(credentials, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := localfs.ProtectWindowsData(credentials); err != nil {
		t.Fatal(err)
	}
	private := filepath.Join(credentials, "worker-only")
	if err := os.WriteFile(private, []byte("worker data"), 0o600); err != nil {
		t.Fatal(err)
	}
	sibling := filepath.Join(root, "other-attempt")
	if err := os.Mkdir(sibling, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := localfs.ProtectWindowsData(sibling); err != nil {
		t.Fatal(err)
	}
	siblingFile := filepath.Join(sibling, "other-work")
	if err := os.WriteFile(siblingFile, []byte("another attempt's data"), 0o600); err != nil {
		t.Fatal(err)
	}
	attempt := filepath.Join(root, "attempt")
	d := contract.AttemptDirs{Root: attempt, Work: filepath.Join(attempt, "work"), Tmp: filepath.Join(attempt, "tmp"),
		Scratch: filepath.Join(attempt, "scratch"), Checkpoint: filepath.Join(attempt, "checkpoint")}
	for _, dir := range []string{d.Work, d.Tmp, d.Scratch, d.Checkpoint} {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	helper := filepath.Join(d.Work, "helper.exe")
	in, err := os.Open(exe)
	if err != nil {
		t.Fatal(err)
	}
	defer in.Close()
	out, err := os.Create(helper)
	if err != nil {
		t.Fatal(err)
	}
	_, err = io.Copy(out, in)
	out.Close()
	if err != nil {
		t.Fatal(err)
	}
	var logs bytes.Buffer
	var custody contract.Custody
	spec := contract.ProcessSpec{Ref: contract.AttemptRef{Job: "windows", Attempt: 1}, Dirs: d,
		Env: map[string]string{"MYCE_TEST_HELPER": "parent", "MYCE_TEST_STDIN": streams,
			"MyCe_Token": "fixture", contract.EnvCheckpointProt: contract.CheckpointProtocolFiles},
		Command: []string{helper, "-test.run=^TestWindowsChild$", "--", private, siblingFile, strconv.Itoa(os.Getpid())},
		Logs:    &logs, MemoryLimit: 512 << 20, Record: func(c contract.Custody) error {
			custody = c
			if _, err := os.Stat(filepath.Join(d.Work, "ready")); !errors.Is(err, os.ErrNotExist) {
				return errors.New("the command ran before custody was recorded")
			}
			return nil
		}}
	r := New(Config{StateRoot: root, Launcher: testWindowsLauncher(t)}).(*Runner)
	p, err := r.Start(context.Background(), spec)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = p.Kill() })
	if got := p.Custody(); got != custody || r.Exited(got) {
		t.Fatalf("missing live custody: %+v", got)
	}
	waitForTestPath(t, filepath.Join(d.Work, "ready"), p, &logs)
	reading, err := p.Reading()
	if err != nil || reading.Footprint["ram"] == 0 {
		t.Fatalf("memory reading %+v, %v", reading, err)
	}
	if err := p.Terminate(); err != nil {
		t.Fatal(err)
	}
	select {
	case exit := <-p.Done():
		if exit.Code != 0 || exit.Cause != nil || exit.RAMPeak == 0 {
			t.Fatalf("exit %+v, logs %s", exit, &logs)
		}
	case <-time.After(15 * time.Second):
		t.Fatal("the command or its descendant did not leave")
	}
	if !r.Exited(custody) || !strings.Contains(logs.String(), "native checkpoint saved") {
		t.Fatalf("release or logs missing: %s", &logs)
	}
	for _, name := range []string{filepath.Join(d.Work, "result"), filepath.Join(d.Checkpoint, "generation.json")} {
		if data, err := os.ReadFile(name); err != nil || len(data) == 0 {
			t.Fatalf("job file %s: %q, %v", filepath.Base(name), data, err)
		}
	}

	spec.Record = func(contract.Custody) error { return errors.New("custody refused") }
	if _, err := r.Start(context.Background(), spec); err == nil || !strings.Contains(err.Error(), "custody refused") {
		t.Fatalf("record failure: %v", err)
	}
	spec.Record = func(contract.Custody) error { return windows.ERROR_DISK_FULL }
	_, err = r.Start(t.Context(), spec)
	var failure *contract.CauseError
	if !errors.Is(err, windows.ERROR_DISK_FULL) || !errors.As(err, &failure) || failure.Cause.Class != "host" || failure.Cause.Code != contract.CauseDiskHeadroom {
		t.Fatalf("disk pressure while recording Windows custody: %v", err)
	}
}

func waitForTestPath(t *testing.T, path string, p contract.Process, logs *bytes.Buffer) {
	t.Helper()
	deadline := time.NewTimer(15 * time.Second)
	defer deadline.Stop()
	ticks := time.NewTicker(20 * time.Millisecond)
	defer ticks.Stop()
	done := p.Done()
	for {
		select {
		case exit := <-done:
			t.Fatalf("process exited before it was ready: %+v, logs %s", exit, logs)
		case <-deadline.C:
			t.Fatal("process did not become ready")
		case <-ticks.C:
			if _, err := os.Stat(path); err == nil {
				return
			}
		}
	}
}

func TestWindowsChild(t *testing.T) {
	if os.Getenv("MYCE_TEST_HELPER") == "parent" {
		if _, err := winaccount.Load(); !errors.Is(err, windows.ERROR_ACCESS_DENIED) {
			t.Fatalf("runner could load MSI credentials: %v", err)
		}
	}
	switch os.Getenv("MYCE_TEST_HELPER") {
	case "descendant":
		if err := os.WriteFile("descendant", []byte("running"), 0o600); err != nil {
			t.Fatal(err)
		}
		// The job must kill this process when the main command exits.
		time.Sleep(2 * time.Minute)
		os.Exit(42)
	case "parent":
	default:
		return
	}
	for _, private := range os.Args[len(os.Args)-3 : len(os.Args)-1] {
		if _, err := os.ReadFile(private); !os.IsPermission(err) {
			t.Fatalf("read a private file %s: %v", filepath.Base(private), err)
		}
	}
	private := os.Args[len(os.Args)-3]
	acl, err := windows.CreateFile(windows.StringToUTF16Ptr(private), windows.WRITE_DAC,
		windows.FILE_SHARE_READ|windows.FILE_SHARE_WRITE, nil, windows.OPEN_EXISTING, 0, 0)
	if err == nil {
		windows.CloseHandle(acl)
		t.Fatal("the job could rewrite permissions on the worker's file")
	}
	if !os.IsPermission(err) {
		t.Fatalf("open worker file for ACL update: %v", err)
	}
	pid, err := strconv.ParseUint(os.Args[len(os.Args)-1], 10, 32)
	if err != nil {
		t.Fatal(err)
	}
	for _, access := range []uint32{windows.PROCESS_VM_READ, windows.PROCESS_VM_WRITE, windows.PROCESS_DUP_HANDLE, windows.WRITE_DAC} {
		if handle, err := windows.OpenProcess(access, false, uint32(pid)); !os.IsPermission(err) {
			if handle != 0 {
				windows.CloseHandle(handle)
			}
			t.Fatalf("open the worker process with access %#x: %v", access, err)
		}
	}
	if _, ok := os.LookupEnv(contract.EnvToken); ok {
		t.Fatal("the job received a fleet variable")
	}
	if os.Getenv("MYCE_TEST_STDIN") == "default" {
		testWindowsChildPipe(t)
		testWindowsNestedWrite(t)
	}
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	c := exec.Command(exe, "-test.run=^TestWindowsChild$")
	c.Env = append(os.Environ(), "MYCE_TEST_HELPER=descendant")
	// The toolchain canary leaves stdin nil to use Go's normal null input.
	// The custody canary verifies subtree release independently of that.
	if os.Getenv("MYCE_TEST_STDIN") == "explicit" {
		c.Stdin = os.Stdin
	}
	c.Stdout, c.Stderr = os.Stdout, os.Stderr
	if err := c.Start(); err != nil {
		t.Fatal(err)
	}
	for {
		if _, err := os.Stat("descendant"); err == nil {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if err := os.WriteFile("ready", []byte("ready"), 0o600); err != nil {
		t.Fatal(err)
	}
	for {
		if _, err := os.Stat(os.Getenv("MYCE_CHECKPOINT_REQUEST_FILE")); err == nil {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	for _, path := range []string{"result", `..\checkpoint\generation.json`} {
		if err := os.WriteFile(path, []byte("saved"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	fmt.Println("native checkpoint saved")
}

func testWindowsChildPipe(t *testing.T) {
	t.Helper()
	// The Node test runner uses libuv's named pipes for child stdio. Both
	// ends request WRITE_DAC, with no caller-supplied descriptor.
	name := windows.StringToUTF16Ptr(`\\.\pipe\myce-test-` + rand.Text())
	server, err := windows.CreateNamedPipe(name, windows.PIPE_ACCESS_DUPLEX|windows.WRITE_DAC|windows.FILE_FLAG_FIRST_PIPE_INSTANCE,
		windows.PIPE_TYPE_BYTE|windows.PIPE_READMODE_BYTE|windows.PIPE_WAIT, 1, 65536, 65536, 0, nil)
	if err != nil {
		t.Fatalf("create child stdio pipe: %v", err)
	}
	defer windows.CloseHandle(server)
	client, err := windows.CreateFile(name, windows.GENERIC_READ|windows.GENERIC_WRITE|windows.WRITE_DAC,
		0, nil, windows.OPEN_EXISTING, 0, 0)
	if err != nil {
		dacl, aclErr := windows.GetSecurityInfo(server, windows.SE_KERNEL_OBJECT, windows.DACL_SECURITY_INFORMATION|windows.LABEL_SECURITY_INFORMATION)
		t.Fatalf("open child stdio pipe: %v, descriptor %v (%v)", err, dacl, aclErr)
	}
	windows.CloseHandle(client)
}

func testWindowsNestedWrite(t *testing.T) {
	t.Helper()
	root := os.TempDir()
	dir := filepath.Join(root, "nested", "cache")
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "result"), []byte("written"), 0o600); err != nil {
		for _, path := range []string{root, filepath.Dir(dir), dir} {
			sd, err := windows.GetNamedSecurityInfo(path, windows.SE_FILE_OBJECT, windows.DACL_SECURITY_INFORMATION|windows.LABEL_SECURITY_INFORMATION)
			t.Logf("%s descriptor: %v (%v)", filepath.Base(path), sd, err)
		}
		t.Fatal(err)
	}
}

func testWindowsLauncher(t *testing.T) string {
	t.Helper()
	path := os.Getenv("MYCE_TEST_BOOTSTRAP")
	if path == "" {
		t.Skip("install a test Windows runner and set MYCE_TEST_BOOTSTRAP to its installed myce.exe")
	}
	return path
}

func TestWindowsJobLastHandleClosesTree(t *testing.T) {
	launcher := testWindowsLauncher(t)
	if root := os.Getenv("MYCE_TEST_DROP_JOB"); root != "" {
		// Leave the worker process without cleaning up the live runtime.
		r := New(Config{StateRoot: root, Launcher: launcher}).(*Runner)
		d := contract.AttemptDirs{Root: filepath.Join(root, "attempt"), Work: filepath.Join(root, "attempt", "work"),
			Tmp: filepath.Join(root, "attempt", "tmp")}
		p, err := r.Start(t.Context(), contract.ProcessSpec{Dirs: d,
			Command: []string{"cmd.exe", "/d", "/c", "echo ready > ready && ping -n 6 127.0.0.1 > NUL && echo done > finished"}})
		if err != nil {
			t.Fatal(err)
		}
		waitForTestPath(t, filepath.Join(d.Work, "ready"), p, &bytes.Buffer{})
		fmt.Println(p.Custody().Group)
		return
	}

	root := t.TempDir()
	d := contract.AttemptDirs{Root: filepath.Join(root, "attempt"), Work: filepath.Join(root, "attempt", "work"),
		Tmp: filepath.Join(root, "attempt", "tmp")}
	for _, dir := range []string{d.Work, d.Tmp} {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	marker := filepath.Join(d.Work, "finished")
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	worker := exec.CommandContext(t.Context(), exe, "-test.run=^TestWindowsJobLastHandleClosesTree$")
	worker.Env = append(os.Environ(), "MYCE_TEST_DROP_JOB="+root)
	out, err := worker.CombinedOutput()
	if err != nil {
		t.Fatalf("start and exit test worker: %v\n%s", err, out)
	}
	group := strings.TrimSpace(strings.Split(string(out), "\n")[0])
	r := New(Config{StateRoot: root, Launcher: launcher}).(*Runner)
	deadline := time.NewTimer(5 * time.Second)
	defer deadline.Stop()
	ticks := time.NewTicker(20 * time.Millisecond)
	defer ticks.Stop()
	for !r.Exited(contract.Custody{Group: group}) {
		select {
		case <-deadline.C:
			t.Fatalf("the job survived loss of the worker: %s", out)
		case <-ticks.C:
		}
	}
	if _, err := os.Stat(marker); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("the command finished after its job handle was closed: %v", err)
	}
}
