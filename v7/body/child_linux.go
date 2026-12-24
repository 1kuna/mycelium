package body

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"os/signal"
	"strings"
	"sync"
	"syscall"

	"golang.org/x/sys/unix"
)

// Run runs c in the view mounted at dir: its own processes, users' ids as at
// home, and nothing of this guest but its devices and the folders in c.Bind.
func (v *View) Run(dir string, c Child) (e Ending) {
	c.Root = dir + "/m"
	cmd := exec.Command("/proc/self/exe")
	cmd.Args, cmd.Env = []string{insideName}, []string{}
	cmd.SysProcAttr = &syscall.SysProcAttr{Cloneflags: syscall.CLONE_NEWPID | syscall.CLONE_NEWNS | syscall.CLONE_NEWUTS | syscall.CLONE_NEWIPC}
	if !c.Net {
		cmd.SysProcAttr.Cloneflags |= syscall.CLONE_NEWNET
	}
	var ps [4][2]*os.File // what it is, how it ends, its output and its errors
	for i := range ps {
		r, w, err := os.Pipe()
		if err != nil {
			return Ending{Why: "here: " + err.Error()}
		}
		defer r.Close()
		defer w.Close()
		ps[i] = [2]*os.File{r, w}
	}
	spec, verdict, outs := ps[0], ps[1], ps[2:]
	cmd.ExtraFiles = []*os.File{spec[0], verdict[1]}
	cmd.Stdout, cmd.Stderr = outs[0][1], outs[1][1]
	for _, p := range outs {
		_ = p[1].Chown(c.UID, c.GID) // it may open its own output by name
	}
	if err := cmd.Start(); err != nil {
		return Ending{Why: "here: " + err.Error()}
	}
	spec[0].Close()
	for _, p := range ps[1:] {
		p[1].Close()
	}
	var wg sync.WaitGroup
	for i, p := range outs {
		wg.Go(func() {
			b := make([]byte, 64<<10)
			for {
				n, err := p[0].Read(b)
				if n > 0 {
					c.Emit(Out{uint32(i + 1), b[:n]})
				}
				if err != nil {
					return
				}
			}
		})
	}
	v.OnDistrust(func() { _ = cmd.Process.Kill() })
	_ = json.NewEncoder(spec[1]).Encode(c)
	spec[1].Close()
	for in := json.NewDecoder(verdict[0]); ; {
		var m Ending
		if in.Decode(&m) != nil {
			break
		}
		if m.Up {
			c.Started(func(s syscall.Signal) { _ = cmd.Process.Signal(s) })
		} else {
			e = m
		}
	}
	wg.Wait()
	_ = cmd.Wait()
	if e.Why == "" && !e.Over {
		e.Why = "stopped without a verdict"
	}
	if _, why := v.Seen(); why != "" {
		e.Why, e.Closed = why, v.Met()
	}
	return e
}

const (
	insideName = "myce-inside"
	becomeName = "myce-become"
)

// Reexec continues as one of the steps between a guest and a child. It must
// be called first in main.
func Reexec() {
	switch os.Args[0] {
	case insideName:
		inside()
	case becomeName:
		become()
	}
}

func say(e Ending) error { return json.NewEncoder(os.NewFile(4, "v")).Encode(e) }

func must(what string, err error) {
	if err != nil {
		_ = say(Ending{Why: "here: " + what + ": " + err.Error()})
		os.Exit(1)
	}
}

// inside is the first process of a child's private world. It starts the child,
// passes signals on to it and reaps orphans. When the child ends, so does
// everything it left behind.
func inside() {
	var s Child
	must("files", unix.CloseRange(3, 1<<30, unix.CLOSE_RANGE_CLOEXEC)) // what the guest has open is not the child's
	spec, _ := io.ReadAll(os.NewFile(3, "s"))
	must("spec", json.Unmarshal(spec, &s))
	sig := make(chan os.Signal, 8)
	signal.Notify(sig, syscall.SIGTERM, syscall.SIGINT, syscall.SIGHUP, syscall.SIGUSR1, syscall.SIGUSR2, syscall.SIGQUIT, syscall.SIGPIPE)
	must("mounts", unix.Mount("", "/", "", unix.MS_REC|unix.MS_PRIVATE, ""))
	must("proc", unix.Mount("proc", s.Root+"/proc", "proc", unix.MS_NOSUID, ""))
	var group *os.File
	if s.Group != "" {
		var err error
		group, err = os.Open(s.Group)
		must("group", err)
	}
	must("sys", unix.Mount("/sys", s.Root+"/sys", "", unix.MS_BIND, ""))
	must("sys", unix.Mount("", s.Root+"/sys", "", unix.MS_BIND|unix.MS_REMOUNT|unix.MS_RDONLY, ""))
	must("dev", devices(s.Root+"/dev"))
	for _, b := range s.Bind {
		must("folder "+b[1], os.MkdirAll(s.Root+b[1], 0o755))
		must("folder "+b[1], unix.Mount(b[0], s.Root+b[1], "", unix.MS_BIND, ""))
	}
	_ = unix.Sethostname([]byte(s.Host))
	loUp()
	must("root", pivot(s.Root))
	null, err := os.Open("/dev/null")
	must("input", err)
	pr, pw, err := os.Pipe()
	must("pipe", err)
	c := exec.Command("/proc/self/exe")
	c.Args, c.Env, c.Dir = []string{becomeName}, []string{}, "/"
	c.Stdin, c.Stdout, c.Stderr, c.ExtraFiles = null, os.Stdout, os.Stderr, []*os.File{pr}
	gs := make([]uint32, len(s.Groups))
	for i, g := range s.Groups {
		gs[i] = uint32(g)
	}
	c.SysProcAttr = &syscall.SysProcAttr{Setsid: true, Credential: &syscall.Credential{Uid: uint32(s.UID), Gid: uint32(s.GID), Groups: gs}}
	if group != nil { // this process stays outside, to say how it ended
		c.SysProcAttr.UseCgroupFD, c.SysProcAttr.CgroupFD = true, int(group.Fd())
	}
	must("start", c.Start())
	pr.Close()
	_, _ = pw.Write(spec)
	pw.Close()
	must("verdict", say(Ending{Up: true}))
	go func() {
		for g := range sig {
			_ = syscall.Kill(-c.Process.Pid, g.(syscall.Signal))
		}
	}()
	for {
		var ws syscall.WaitStatus
		pid, err := syscall.Wait4(-1, &ws, 0, nil)
		if err == syscall.EINTR {
			continue
		}
		must("wait", err)
		if pid != c.Process.Pid {
			continue
		}
		e := Ending{Code: ws.ExitStatus(), Over: true}
		if ws.Signaled() {
			e.Code, e.Signal = 128+int(ws.Signal()), int(ws.Signal())
		}
		must("verdict", say(e))
		os.Exit(0)
	}
}

// pivot makes root the real one: programs in a chroot can't make sandboxes of
// their own.
func pivot(root string) error {
	return errors.Join(unix.Mount(root, root, "", unix.MS_BIND|unix.MS_REC, ""), os.Chdir(root), unix.PivotRoot(".", "."), unix.Unmount(".", unix.MNT_DETACH), os.Chdir("/"))
}

// become turns into the job's program.
func become() {
	quit := func(code int, err error) {
		if err != nil {
			fmt.Fprintln(os.Stderr, "myce:", err)
			os.Exit(code)
		}
	}
	var s Child
	b, _ := io.ReadAll(os.NewFile(3, "s"))
	quit(126, json.Unmarshal(b, &s))
	unix.CloseOnExec(3)
	syscall.Umask(s.Umask)
	quit(126, os.Chdir(s.Cwd))
	os.Clearenv()
	for _, e := range s.Env {
		k, val, _ := strings.Cut(e, "=")
		_ = os.Setenv(k, val)
	}
	p, err := exec.LookPath(s.Path) // by the job's own PATH
	quit(127, err)
	quit(126, fmt.Errorf("%s: %w", p, syscall.Exec(p, s.Argv, s.Env)))
}

// devices gives a child the devices every program may expect and no others.
func devices(at string) error {
	if err := unix.Mount("dev", at, "tmpfs", unix.MS_NOSUID, "mode=755,size=64k"); err != nil {
		return err
	}
	for _, d := range []string{"null", "zero", "full", "random", "urandom", "tty"} {
		f, err := os.Create(at + "/" + d)
		if err != nil {
			return err
		}
		f.Close()
		if err := unix.Mount("/dev/"+d, at+"/"+d, "", unix.MS_BIND, ""); err != nil {
			return err
		}
	}
	for n, t := range map[string]string{"fd": "/proc/self/fd", "stdin": "/proc/self/fd/0", "stdout": "/proc/self/fd/1", "stderr": "/proc/self/fd/2", "ptmx": "pts/ptmx"} {
		if err := os.Symlink(t, at+"/"+n); err != nil {
			return err
		}
	}
	for n, fs := range map[string][2]string{"shm": {"tmpfs", "mode=1777"}, "pts": {"devpts", "newinstance,ptmxmode=0666,mode=620"}} {
		if err := os.Mkdir(at+"/"+n, 0o755); err != nil {
			return err
		}
		if err := unix.Mount(n, at+"/"+n, fs[0], unix.MS_NOSUID, fs[1]); err != nil {
			return err
		}
	}
	return nil
}

func loUp() {
	fd, err := unix.Socket(unix.AF_INET, unix.SOCK_DGRAM, 0)
	if err != nil {
		return
	}
	defer unix.Close(fd)
	if r, err := unix.NewIfreq("lo"); err == nil {
		r.SetUint16(unix.IFF_UP | unix.IFF_RUNNING)
		_ = unix.IoctlIfreq(fd, unix.SIOCSIFFLAGS, r)
	}
}
