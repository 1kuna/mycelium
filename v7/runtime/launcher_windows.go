package runtime

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"syscall"
	"time"
	"unsafe"

	"github.com/Microsoft/go-winio"
	"golang.org/x/sys/windows"

	"mycelium/v7/contract"
	"mycelium/v7/winaccount"
)

// The worker and launcher come from the same installed executable. Reject
// an older bootstrap before it can accept this protocol's launch request.
const childMarker = "_windows-attempt-ack"
const windowsLaunchAccepted = '\x06'
const windowsBootstrapTimeout = 10 * time.Second

func windowsBootstrapContext(ctx context.Context, timeout time.Duration, reason string) (context.Context, context.CancelFunc) {
	return context.WithTimeoutCause(ctx, timeout, &contract.CauseError{Cause: contract.Cause{
		Operation: "launch", Class: "host", Code: launchUnavailable, Reason: reason,
	}})
}

var createWithLogon = windows.NewLazySystemDLL("advapi32.dll").NewProc("CreateProcessWithLogonW")
var waitNamedPipe = kernel.NewProc("WaitNamedPipeW")

type windowsLaunch struct {
	Argv, Env []string
	Dir       string
	Status    windows.Handle // non-inheritable writer in the suspended launcher
	Before    *time.Duration // the reading of contract.SinceBoot from which it may not begin; nil sets no limit

	startDeadline func() *time.Duration // read once the start is recorded
}

// Keep launch failures off the job's stdout/stderr pipe. Only the trusted
// launcher receives this handle. An older launcher ignores the extra JSON
// field and Windows closes its writer on exit.
func launchStatusPipe(process windows.Handle) (*os.File, windows.Handle, error) {
	var read, write, remote windows.Handle
	if err := windows.CreatePipe(&read, &write, nil, 0); err != nil {
		return nil, 0, err
	}
	defer windows.CloseHandle(write)
	if err := windows.DuplicateHandle(windows.CurrentProcess(), write, process, &remote, 0, false, windows.DUPLICATE_SAME_ACCESS); err != nil {
		windows.CloseHandle(read)
		return nil, 0, err
	}
	return os.NewFile(uintptr(read), "Windows launch status"), remote, nil
}

func startWindowsLauncher(launcher, pipe string, creds winaccount.Credentials) (windows.ProcessInformation, error) {
	var proc windows.ProcessInformation
	info := windows.StartupInfo{Cb: uint32(unsafe.Sizeof(windows.StartupInfo{}))}
	line := windows.StringToUTF16Ptr(windows.ComposeCommandLine([]string{launcher, childMarker, pipe}))
	// Only the installed launcher starts through Secondary Logon. The worker
	// attaches it to the job while suspended, before it accepts any job input.
	flags := uintptr(windows.CREATE_SUSPENDED | windows.CREATE_NO_WINDOW)
	ok, _, err := createWithLogon.Call(
		uintptr(unsafe.Pointer(windows.StringToUTF16Ptr(creds.Name))),
		uintptr(unsafe.Pointer(windows.StringToUTF16Ptr("."))),
		uintptr(unsafe.Pointer(windows.StringToUTF16Ptr(creds.Password))),
		0, uintptr(unsafe.Pointer(windows.StringToUTF16Ptr(launcher))), uintptr(unsafe.Pointer(line)),
		flags, 0, uintptr(unsafe.Pointer(windows.StringToUTF16Ptr(filepath.Dir(launcher)))),
		uintptr(unsafe.Pointer(&info)), uintptr(unsafe.Pointer(&proc)))
	if ok == 0 {
		return proc, fmt.Errorf("start the local runner account through Windows Secondary Logon: %w", err)
	}
	return proc, nil
}

func launcherLogon(process windows.Handle, expected *windows.SID) (*windows.SID, error) {
	var token windows.Token
	if err := windows.OpenProcessToken(process, windows.TOKEN_QUERY, &token); err != nil {
		return nil, err
	}
	defer token.Close()
	user, err := token.GetTokenUser()
	if err != nil {
		return nil, err
	}
	if !user.User.Sid.Equals(expected) {
		return nil, errors.New("Windows runner logged on as an unexpected user")
	}
	groups, err := token.GetTokenGroups()
	if err != nil {
		return nil, err
	}
	var logon *windows.SID
	for _, group := range groups.AllGroups() {
		if group.Sid.IsWellKnown(windows.WinBuiltinAdministratorsSid) {
			return nil, errors.New("Windows runner account is a member of Administrators")
		}
		if group.Attributes&windows.SE_GROUP_LOGON_ID == windows.SE_GROUP_LOGON_ID {
			logon, err = group.Sid.Copy()
			if err != nil {
				return nil, err
			}
		}
	}
	if logon == nil {
		return nil, errors.New("Windows runner has no logon SID")
	}
	return logon, nil
}

func startLaunchPipe(name string, owner, logon *windows.SID) (net.Listener, error) {
	return winio.ListenPipe(name, &winio.PipeConfig{
		SecurityDescriptor: "D:P(A;;GA;;;SY)(A;;GA;;;" + owner.String() + ")(A;;GRGW;;;" + logon.String() + ")",
	})
}

// Closing the listener unblocks Accept if the launcher exits before opening
// the pipe. After it connects, the pipe itself reports peer closure.
func waitWindowsLauncher(ctx context.Context, process windows.Handle, listener net.Listener) (net.Conn, error) {
	done, err := windows.CreateEvent(nil, 0, 0, nil)
	if err != nil {
		return nil, fmt.Errorf("create Windows launcher wait event: %w", err)
	}
	defer windows.CloseHandle(done)
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		wait, err := windows.WaitForMultipleObjects([]windows.Handle{done, process}, false, windows.INFINITE)
		if err != nil {
			cancel(fmt.Errorf("wait for Windows launcher: %w", err))
		} else if wait == windows.WAIT_OBJECT_0+1 {
			var code uint32
			if err := windows.GetExitCodeProcess(process, &code); err != nil {
				cancel(fmt.Errorf("read Windows launcher exit code: %w", err))
			} else {
				cancel(fmt.Errorf("Windows launcher exited with code %d before opening its pipe", code))
			}
		}
	}()
	defer func() {
		_ = windows.SetEvent(done)
		<-stopped
	}()
	stop := context.AfterFunc(ctx, func() { listener.Close() })
	defer stop()
	conn, err := listener.Accept()
	if err != nil {
		return nil, fmt.Errorf("connect to the Windows runner launcher: %w", errors.Join(err, context.Cause(ctx)))
	}
	return conn, nil
}

func sendWindowsLaunch(ctx context.Context, process windows.Handle, listener net.Listener, launch windowsLaunch, timeout time.Duration, record func() error) (net.Conn, error) {
	connect, cancel := windowsBootstrapContext(ctx, timeout, "the Windows launcher did not open its pipe")
	conn, err := waitWindowsLauncher(connect, process, listener)
	cancel()
	if err != nil {
		return nil, err
	}
	if record != nil {
		if err := record(); err != nil {
			conn.Close()
			return nil, err
		}
	}
	if launch.startDeadline != nil {
		launch.Before = launch.startDeadline()
	}
	if err := confirmWindowsLaunch(ctx, conn, launch, timeout); err != nil {
		conn.Close()
		return nil, err
	}
	return conn, nil
}

func confirmWindowsLaunch(ctx context.Context, conn net.Conn, launch windowsLaunch, timeout time.Duration) error {
	if err := context.Cause(ctx); err != nil {
		return err
	}
	const missingAck = "the Windows launcher did not acknowledge the launch request"
	handoff, cancel := windowsBootstrapContext(ctx, timeout, missingAck)
	defer cancel()
	stop := context.AfterFunc(handoff, func() { conn.Close() })
	err := json.NewEncoder(conn).Encode(launch)
	if err == nil {
		// A successful Write may only have filled the kernel's pipe buffer.
		// Read exactly the acknowledgement so subsequent bytes remain job logs.
		var ack [1]byte
		_, err = io.ReadFull(conn, ack[:])
		if err == nil && ack[0] != windowsLaunchAccepted {
			err = errors.New("invalid Windows launcher acknowledgement")
		}
	}
	stop()
	if cause := context.Cause(handoff); cause != nil {
		return errors.Join(err, cause)
	}
	if err != nil {
		return &contract.CauseError{Cause: contract.Cause{
			Operation: "launch", Class: "host", Code: launchUnavailable,
			Reason: missingAck,
		}, Err: err}
	}
	return nil
}

// RunTestChild runs fixture children on Windows, where suites do not use the
// Unix scratch directory lock.
func RunTestChild() { RunChild() }

// RunChild dispatches the trusted bootstrap in the dedicated account. Any
// process it starts inherits the existing Job Object before it executes.
func RunChild() {
	if len(os.Args) != 3 || os.Args[1] != childMarker {
		return
	}
	os.Exit(runWindowsChild(os.Args[2]))
}

func runWindowsChild(pipe string) int {
	name := windows.StringToUTF16Ptr(pipe)
	handle, err := windows.CreateFile(name, windows.GENERIC_READ|windows.GENERIC_WRITE, 0, nil,
		windows.OPEN_EXISTING, windows.SECURITY_SQOS_PRESENT|windows.SECURITY_IDENTIFICATION, 0)
	if errors.Is(err, windows.ERROR_PIPE_BUSY) {
		if ready, _, _ := waitNamedPipe.Call(uintptr(unsafe.Pointer(name)), uintptr(windows.INFINITE)); ready == 0 {
			return 1
		}
		handle, err = windows.CreateFile(name, windows.GENERIC_READ|windows.GENERIC_WRITE, 0, nil,
			windows.OPEN_EXISTING, windows.SECURITY_SQOS_PRESENT|windows.SECURITY_IDENTIFICATION, 0)
	}
	if err != nil {
		return 1
	}
	// A synchronous pipe handle can be inherited directly as stdout and
	// stderr. The launcher can exit as soon as the main command exits even
	// if its descendants still hold the pipe open.
	conn := os.NewFile(uintptr(handle), "Windows attempt pipe")
	defer conn.Close()
	var launch windowsLaunch
	if err := json.NewDecoder(conn).Decode(&launch); err != nil {
		fmt.Fprintln(conn, "read launch request:", err)
		return 1
	}
	if len(launch.Argv) == 0 || !filepath.IsAbs(launch.Argv[0]) {
		return 1
	}
	cmd := exec.Command(launch.Argv[0], launch.Argv[1:]...)
	cmd.Env, cmd.Dir = launch.Env, launch.Dir
	cmd.Stdout, cmd.Stderr = conn, conn
	cmd.SysProcAttr = &syscall.SysProcAttr{HideWindow: true, CreationFlags: windows.CREATE_NO_WINDOW}
	if _, err := conn.Write([]byte{windowsLaunchAccepted}); err != nil {
		return 1
	}
	return runWindowsCommand(cmd, launch.Status, func(cmd *exec.Cmd) error {
		if !mayBegin(launch.Before) {
			return errContactLost
		}
		return cmd.Start()
	})
}

func runWindowsCommand(cmd *exec.Cmd, status windows.Handle, start func(*exec.Cmd) error) int {
	err := start(cmd)
	if status != 0 { // an older worker supplies only the log pipe
		if code := launchResource(err); code != "" {
			if errno := launchErrno(err); errno != 0 {
				code += "\n" + strconv.FormatUint(uint64(errno), 10)
			}
			var written uint32
			_ = windows.WriteFile(status, []byte(code), &written, nil)
		}
		windows.CloseHandle(status)
	}
	if err != nil {
		fmt.Fprintln(cmd.Stderr, "start Windows command:", err)
		return 1
	}
	if err := cmd.Wait(); err != nil {
		var exit *exec.ExitError
		if errors.As(err, &exit) {
			return exit.ExitCode()
		}
		fmt.Fprintln(cmd.Stderr, "wait for Windows command:", err)
		return 1
	}
	return 0
}

func grantLogon(path string, owner, logon *windows.SID) error {
	const deleteChild = 0x0040
	const access = windows.FILE_GENERIC_READ | windows.FILE_GENERIC_WRITE | windows.FILE_GENERIC_EXECUTE | windows.DELETE | deleteChild
	sd, err := windows.SecurityDescriptorFromString("D:P(A;OICI;RC;;;OW)(A;OICI;FA;;;SY)(A;OICI;FA;;;" +
		owner.String() + ")(A;OICI;0x" + strconv.FormatUint(uint64(access), 16) + ";;;" + logon.String() + ")")
	if err != nil {
		return err
	}
	dacl, _, err := sd.DACL()
	if err != nil {
		return err
	}
	return windows.SetNamedSecurityInfo(path, windows.SE_FILE_OBJECT,
		windows.DACL_SECURITY_INFORMATION|windows.PROTECTED_DACL_SECURITY_INFORMATION, nil, nil, dacl, nil)
}

func protectLauncher(proc windows.ProcessInformation, owner, logon *windows.SID) error {
	sd, err := windows.SecurityDescriptorFromString("D:P(A;;RC;;;OW)(A;;GA;;;SY)(A;;GA;;;" +
		owner.String() + ")(A;;GA;;;" + logon.String() + ")")
	if err != nil {
		return err
	}
	dacl, _, err := sd.DACL()
	if err != nil {
		return err
	}
	for _, handle := range []windows.Handle{proc.Process, proc.Thread} {
		if err := windows.SetSecurityInfo(handle, windows.SE_KERNEL_OBJECT,
			windows.DACL_SECURITY_INFORMATION|windows.PROTECTED_DACL_SECURITY_INFORMATION, nil, nil, dacl, nil); err != nil {
			return err
		}
	}
	return nil
}
