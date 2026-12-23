package body

import (
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"syscall"
	"time"

	"golang.org/x/sys/unix"
)

// GuestOS is what processes from elsewhere find here.
const GuestOS = "linux"

// Virtual says whether a guest here is a machine with a kernel of its own.
// Linux needs none: the guest is this program again, alone in a sandbox.
const Virtual = false

// Intel reports whether guests here can run Intel programs: this machine is
// an ARM one with a translator in the folder at.
func Intel(at string) bool {
	st, err := os.Stat(filepath.Join(at, "FEX"))
	return runtime.GOARCH == "arm64" && err == nil && st.Mode().IsRegular()
}

const homeFD = 3

type sandbox struct {
	cmd  *exec.Cmd
	conn int
	over chan struct{}
}

func startGuest(_, _ string, m Machine, console *os.File) (guest, error) {
	bwrap, err := exec.LookPath("bwrap")
	if err != nil {
		return nil, err
	}
	exe, err := os.Executable()
	if err != nil {
		return nil, err
	}
	ends, err := unix.Socketpair(unix.AF_UNIX, unix.SOCK_STREAM|unix.SOCK_CLOEXEC, 0)
	if err != nil {
		return nil, err
	}
	theirs := os.NewFile(uintptr(ends[1]), "guest")
	defer theirs.Close()
	a := []string{"--unshare-user", "--unshare-pid", "--unshare-ipc", "--unshare-uts", "--die-with-parent", "--uid", "0", "--gid", "0", "--cap-add", "ALL",
		"--as-pid-1", "--argv0", "/init", "--ro-bind", exe, "/init", "--proc", "/proc", "--dev", "/dev", "--dev-bind", "/dev/fuse", "/dev/fuse",
		"--ro-bind", "/sys", "/sys", "--tmpfs", Room, "--ro-bind-try", "/etc/resolv.conf", Room + "/resolv.conf", "--bind", m.Disk, Room + "/disk"}
	if !m.Network {
		a = append(a, "--unshare-net")
	}
	for i, s := range m.Shares {
		how := "--bind"
		if s.ReadOnly {
			how = "--ro-bind"
		}
		a = append(a, how, s.Path, Room+"/shared/"+strconv.Itoa(i))
	}
	if m.Intel {
		a = append(a, "--ro-bind", m.Translator, Room+"/intel", "--bind", m.Kept, Room+"/intel-cache")
	}
	s := &sandbox{cmd: exec.Command(bwrap, append(a, "--", "/init", "here")...), conn: ends[0], over: make(chan struct{})}
	s.cmd.Env, s.cmd.Stdout, s.cmd.Stderr, s.cmd.ExtraFiles = []string{}, console, console, []*os.File{theirs}
	s.cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true} // a signal for the process around it is that one's to pass on
	if err := s.cmd.Start(); err != nil {
		unix.Close(ends[0])
		return nil, err
	}
	go func() { _ = s.cmd.Wait(); close(s.over) }()
	return s, nil
}

// dial hands the guest one end of a new connection. The byte with it says
// which of its two ports is meant.
func (s *sandbox) dial(port uint32) (*os.File, error) {
	select {
	case <-s.over:
		return nil, errors.New("the guest has stopped")
	default:
	}
	p, err := unix.Socketpair(unix.AF_UNIX, unix.SOCK_STREAM|unix.SOCK_CLOEXEC|unix.SOCK_NONBLOCK, 0)
	if err != nil {
		return nil, err
	}
	err = unix.Sendmsg(s.conn, []byte{byte(port - homePort)}, unix.UnixRights(p[1]), nil, 0)
	unix.Close(p[1])
	if err != nil {
		unix.Close(p[0])
		return nil, err
	}
	f := os.NewFile(uintptr(p[0]), "guest")
	if port == controlPort { // sending succeeds before anyone is there: wait for a word
		_ = f.SetReadDeadline(time.Now().Add(5 * time.Second))
		if _, err := f.Read(make([]byte, 1)); err != nil {
			f.Close()
			return nil, fmt.Errorf("the guest does not answer: %w", err)
		}
	}
	return f, nil
}

func (s *sandbox) wait() { <-s.over }
func (s *sandbox) close() {
	_ = s.cmd.Process.Signal(syscall.SIGKILL) // the sandbox and all in it end with its first process
	<-s.over
}

// Here says that this guest is a sandbox: it shares the kernel of the machine
// underneath, and knows only one of its users.
func Here() bool { return len(os.Args) > 1 && os.Args[1] == "here" }

// take gets connections from the machine underneath and gives them to their
// port's server.
func take(serve map[uint32]func(*os.File)) {
	unix.CloseOnExec(homeFD)
	b, oob := make([]byte, 1), make([]byte, 64)
	for {
		n, o, _, _, err := unix.Recvmsg(homeFD, b, oob, unix.MSG_CMSG_CLOEXEC)
		if err == unix.EINTR {
			continue
		}
		if err != nil || n == 0 {
			fmt.Println("home is gone:", err)
			return
		}
		ms, err := unix.ParseSocketControlMessage(oob[:o])
		if err != nil || len(ms) == 0 {
			continue
		}
		fds, err := unix.ParseUnixRights(&ms[0])
		if err != nil || len(fds) == 0 {
			continue
		}
		if f := serve[homePort+uint32(b[0])]; f != nil {
			go f(os.NewFile(uintptr(fds[0]), "home"))
		} else {
			unix.Close(fds[0])
		}
	}
}
