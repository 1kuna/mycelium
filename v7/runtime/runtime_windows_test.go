package runtime

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"
	"unicode/utf16"
	"unsafe"

	"golang.org/x/sys/windows"

	"mycelium/v7/contract"
	"mycelium/v7/localfs"
)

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
	id := make([]byte, 16)
	rand.Read(id)
	other, otherSID, err := restrictedAttemptToken(id)
	if err != nil {
		t.Fatal(err)
	}
	other.Close()
	if err := grantAttempt(sibling, otherSID); err != nil {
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
	r := New(Config{}).(*Runner)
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

func TestWindowsJobLastHandleClosesTree(t *testing.T) {
	root := t.TempDir()
	spec := contract.ProcessSpec{Command: []string{"ping.exe", "-n", "90", "127.0.0.1"},
		Dirs: contract.AttemptDirs{Root: root, Tmp: filepath.Join(root, "tmp")}}
	env, err := windowsEnv(spec)
	if err != nil {
		t.Fatal(err)
	}
	exe, err := windowsExecutable(spec.Command[0], root, env["PATH"])
	if err != nil {
		t.Fatal(err)
	}
	id := make([]byte, 16)
	rand.Read(id)
	token, sid, err := restrictedAttemptToken(id)
	if err != nil {
		t.Fatal(err)
	}
	defer token.Close()
	if err := grantAttempt(root, sid); err != nil {
		t.Fatal(err)
	}
	job, err := newJob(jobPrefix+hex.EncodeToString(id), 0, 0, false)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if job != 0 {
			windows.CloseHandle(job)
		}
	}()
	proc, output, err := createWindowsProcess(spec, env, exe, root, token, job)
	if err != nil {
		t.Fatal(err)
	}
	defer output.Close()
	defer windows.CloseHandle(proc.Process)
	defer windows.CloseHandle(proc.Thread)
	before, err := jobStats(job)
	if err != nil || before.Active != 1 {
		t.Fatalf("suspended leader was not already in custody: %+v, %v", before, err)
	}
	if _, err := windows.ResumeThread(proc.Thread); err != nil {
		t.Fatal(err)
	}
	ready := make(chan error, 1)
	go func() {
		_, err := io.ReadFull(output, make([]byte, 1))
		ready <- err
	}()
	select {
	case err := <-ready:
		if err != nil {
			t.Fatalf("process exited before it ran: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("process did not produce output")
	}
	if err := windows.CloseHandle(job); err != nil {
		t.Fatal(err)
	}
	job = 0
	if result, err := windows.WaitForSingleObject(proc.Process, 5000); err != nil || result != windows.WAIT_OBJECT_0 {
		t.Fatalf("the process survived loss of its last job handle: %d, %v", result, err)
	}
}

func TestWindowsNetworkLogonIdentity(t *testing.T) {
	if len(os.Args) >= 4 && os.Args[len(os.Args)-4] == "--network-logon-probe" {
		testNetworkLogonChild(t, os.Args[len(os.Args)-3:])
		return
	}
	root := t.TempDir()
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	sid := windowsLogonSID(t, windows.GetCurrentProcessToken())
	args := []string{exe, "-test.run=^TestWindowsNetworkLogonIdentity$", "--", "--network-logon-probe",
		sid, filepath.Join(root, "result"), root}
	line := windows.StringToUTF16Ptr(windows.ComposeCommandLine(args))
	username := windows.StringToUTF16Ptr("mc-" + rand.Text()[:12])
	domain := windows.StringToUTF16Ptr(".")
	password := windows.StringToUTF16Ptr(rand.Text())
	start := windows.StartupInfo{Cb: uint32(unsafe.Sizeof(windows.StartupInfo{})), Flags: windows.STARTF_USESHOWWINDOW, ShowWindow: windows.SW_HIDE}
	var proc windows.ProcessInformation
	create := windows.NewLazySystemDLL("advapi32.dll").NewProc("CreateProcessWithLogonW")
	win, err := windows.GetSystemWindowsDirectory()
	if err != nil {
		t.Fatal(err)
	}
	environment := utf16.Encode([]rune("SYSTEMROOT=" + win + "\x00\x00"))
	const netCredentialsOnly = 2
	ok, _, err := create.Call(uintptr(unsafe.Pointer(username)), uintptr(unsafe.Pointer(domain)),
		uintptr(unsafe.Pointer(password)), netCredentialsOnly, uintptr(unsafe.Pointer(windows.StringToUTF16Ptr(exe))),
		uintptr(unsafe.Pointer(line)), windows.CREATE_UNICODE_ENVIRONMENT,
		uintptr(unsafe.Pointer(&environment[0])), uintptr(unsafe.Pointer(windows.StringToUTF16Ptr(root))),
		uintptr(unsafe.Pointer(&start)), uintptr(unsafe.Pointer(&proc)))
	if ok == 0 {
		t.Fatal(err)
	}
	defer windows.CloseHandle(proc.Process)
	defer windows.CloseHandle(proc.Thread)
	if result, err := windows.WaitForSingleObject(proc.Process, 10000); err != nil || result != windows.WAIT_OBJECT_0 {
		windows.TerminateProcess(proc.Process, 1)
		t.Fatalf("wait for Secondary Logon process: %d %v", result, err)
	}
	out, err := os.ReadFile(args[len(args)-2])
	if err != nil || string(out) != "ready" {
		var exit uint32
		windows.GetExitCodeProcess(proc.Process, &exit)
		t.Fatalf("Secondary Logon process result: %q, %v (exit %d)", out, err, exit)
	}
}

func windowsLogonSID(t *testing.T, token windows.Token) string {
	t.Helper()
	groups, err := token.GetTokenGroups()
	if err != nil {
		t.Fatal(err)
	}
	for _, group := range groups.AllGroups() {
		if group.Attributes&windows.SE_GROUP_LOGON_ID == windows.SE_GROUP_LOGON_ID {
			return group.Sid.String()
		}
	}
	t.Fatal("no logon SID")
	return ""
}

func testNetworkLogonChild(t *testing.T, args []string) {
	t.Helper()
	result := "bootstrap started"
	defer func() {
		if err := os.WriteFile(args[1], []byte(result), 0o600); err != nil {
			t.Fatal(err)
		}
	}()
	if windowsLogonSID(t, windows.GetCurrentProcessToken()) == args[0] {
		result = "Secondary Logon reused the original logon SID"
		return
	}
	var original windows.Token
	const access = windows.TOKEN_DUPLICATE | windows.TOKEN_ASSIGN_PRIMARY | windows.TOKEN_QUERY | windows.TOKEN_ADJUST_DEFAULT
	if err := windows.OpenProcessToken(windows.CurrentProcess(), access, &original); err != nil {
		result = err.Error()
		return
	}
	defer original.Close()
	authenticated, err := windows.CreateWellKnownSid(windows.WinAuthenticatedUserSid)
	if err != nil {
		result = err.Error()
		return
	}
	disable := windows.SIDAndAttributes{Sid: authenticated}
	var filtered windows.Token
	const disableMaxPrivilege, luaToken = 1, 4
	ok, _, err := createRestrictedToken.Call(uintptr(original), disableMaxPrivilege|luaToken,
		1, uintptr(unsafe.Pointer(&disable)), 0, 0, 0, 0, uintptr(unsafe.Pointer(&filtered)))
	if ok == 0 {
		result = err.Error()
		return
	}
	defer filtered.Close()
	root := args[2]
	spec := contract.ProcessSpec{Command: []string{"cmd.exe", "/d", "/c", "echo ready"},
		Dirs: contract.AttemptDirs{Root: root, Tmp: root}}
	env, err := windowsEnv(spec)
	if err != nil {
		result = err.Error()
		return
	}
	exe, err := windowsExecutable(spec.Command[0], root, env["PATH"])
	if err != nil {
		result = err.Error()
		return
	}
	job, err := newJob(jobPrefix+hex.EncodeToString([]byte(rand.Text())[:16]), 0, 0, false)
	if err != nil {
		result = err.Error()
		return
	}
	defer windows.CloseHandle(job)
	proc, output, err := createWindowsProcess(spec, env, exe, root, filtered, job)
	if err != nil {
		result = err.Error()
		return
	}
	defer output.Close()
	defer windows.CloseHandle(proc.Process)
	defer windows.CloseHandle(proc.Thread)
	if _, err := windows.ResumeThread(proc.Thread); err != nil {
		result = err.Error()
		return
	}
	if wait, err := windows.WaitForSingleObject(proc.Process, 5000); err != nil || wait != windows.WAIT_OBJECT_0 {
		result = fmt.Sprintf("wait for filtered subprocess: %d %v", wait, err)
		return
	}
	if b, err := io.ReadAll(output); err != nil || !strings.Contains(string(b), "ready") {
		result = fmt.Sprintf("filtered subprocess output: %q %v", b, err)
		return
	}
	result = "ready"
}
