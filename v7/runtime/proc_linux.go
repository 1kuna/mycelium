package runtime

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"syscall"

	"golang.org/x/sys/unix"
)

// statFields parses /proc/PID/stat after the command name, which may hold
// spaces and parentheses. Field 3 (state) is index 0.
func statFields(pid int) ([]string, error) {
	data, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", pid))
	if err != nil {
		if os.IsNotExist(err) {
			return nil, syscall.ESRCH
		}
		return nil, err
	}
	i := bytes.LastIndexByte(data, ')')
	if i < 0 {
		return nil, fmt.Errorf("malformed /proc/%d/stat", pid)
	}
	f := strings.Fields(string(data[i+1:]))
	if len(f) < 20 {
		return nil, fmt.Errorf("malformed /proc/%d/stat", pid)
	}
	return f, nil
}

// A leader can exit via pthread_exit while its siblings still fork.
// Field 20 counts the whole thread group, including the zombie leader.
func deadThreadGroup(f []string) bool {
	return (f[0] == "Z" || f[0] == "X") && f[17] == "1"
}

// birthOf is the start time in clock ticks since boot (stat field 22).
func birthOf(pid int) (string, error) {
	f, err := statFields(pid)
	if err != nil {
		return "", err
	}
	return f[19], nil
}

func sameProcess(pid int, birth string) (bool, error) {
	f, err := statFields(pid)
	if err == syscall.ESRCH {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if deadThreadGroup(f) {
		return false, nil
	}
	return birth == "" || f[19] == birth, nil
}

// A seccomp policy may admit pidfd_open and deny pidfd_send_signal.
func checkPidfd() error {
	fd, err := unix.PidfdOpen(os.Getpid(), 0)
	if err != nil {
		return err
	}
	defer unix.Close(fd)
	return unix.PidfdSendSignal(fd, 0, nil, 0)
}

// Pin before verifying membership and birth. Exit and reuse during either
// check can only leave us with a dead handle.
func signalMember(g group, pid int, birth string, sig syscall.Signal) error {
	if pid <= 0 || birth == "" {
		return nil
	}
	fd, err := unix.PidfdOpen(pid, 0)
	if err == unix.ESRCH {
		return nil
	}
	if err != nil {
		return err
	}
	defer unix.Close(fd)
	if member, err := stillMember(g, pid); err != nil || !member {
		return err
	}
	current, err := birthOf(pid)
	if err == nil && current == birth {
		err = unix.PidfdSendSignal(fd, sig, nil, 0)
	}
	if err == unix.ESRCH {
		return nil
	}
	return err
}

type inheritedChild struct {
	birth  string
	reaped chan struct{}
}

// Published once by the worker entry point, before it starts or adopts work.
var inheritedChildren map[int]inheritedChild

// ReapInheritedChildren restores the waits that exec discarded. Only the
// worker's pre-existing direct children are ours to reap here. New launches
// are still waited on by their exec.Cmd. This sends no signals.
func ReapInheritedChildren() error {
	pids, err := children(os.Getpid())
	if err != nil {
		// CONFIG_PROC_CHILDREN is optional. waitid checks the direct
		// relationship without collecting the child or authorizing signals.
		entries, err := os.ReadDir("/proc")
		if err != nil {
			return err
		}
		pids = make(map[int]bool)
		for _, entry := range entries {
			pid, err := strconv.Atoi(entry.Name())
			if err != nil || pid <= 0 {
				continue
			}
			var info unix.Siginfo
			if err := unix.Waitid(unix.P_PID, pid, &info, unix.WEXITED|unix.WNOHANG|unix.WNOWAIT, nil); err == nil {
				pids[pid] = true
			}
		}
	}
	children := make(map[int]inheritedChild)
	for pid := range pids {
		fields, err := statFields(pid)
		if err == syscall.ESRCH {
			continue
		}
		if err != nil {
			return err
		}
		if deadThreadGroup(fields) {
			reapChild(pid)
			continue
		}
		child := inheritedChild{birth: fields[19], reaped: make(chan struct{})}
		children[pid] = child
		go func() {
			reapChild(pid)
			close(child.reaped)
		}()
	}
	inheritedChildren = children
	return nil
}

func reapChild(pid int) {
	for {
		var status unix.WaitStatus
		_, err := unix.Wait4(pid, &status, 0, nil)
		if err != unix.EINTR && (err != nil || status.Exited() || status.Signaled()) {
			return
		}
	}
}

// waitExit blocks until the process with this birth identity exits and, if
// it is a child inherited across exec, until its exit status is collected.
func waitExit(pid int, birth string) error {
	if child, ok := inheritedChildren[pid]; ok && child.birth == birth {
		<-child.reaped
		return nil
	}
	fd, err := unix.PidfdOpen(pid, 0)
	if err == unix.ESRCH {
		return nil
	}
	if err != nil {
		return err
	}
	defer unix.Close(fd)
	if alive, err := sameProcess(pid, birth); err != nil || !alive {
		return err
	}
	return pollExit(fd)
}

func (r *launchMember) start() error {
	r.cmd.SysProcAttr.PidFD = &r.pidfd
	if err := r.cmd.Start(); err != nil {
		return err
	}
	if r.pidfd < 0 {
		return custodyError(errors.New("member launch did not return a pidfd"))
	}
	return nil
}

func (r *launchMember) observe() error { return pollExit(r.pidfd) }
func (r *launchMember) release()       { unix.Close(r.pidfd) }

func launchGroupGone(_ int, err error) bool { return err == syscall.ESRCH }

func pollExit(fd int) error {
	fds := []unix.PollFd{{Fd: int32(fd), Events: unix.POLLIN}}
	for {
		_, err := unix.Poll(fds, -1)
		if err == nil && fds[0].Revents&unix.POLLNVAL != 0 {
			return unix.EBADF
		}
		if err != unix.EINTR {
			return err
		}
	}
}

// setBackground uses the lowest nice level. Raising it back needs
// CAP_SYS_NICE, which a worker without a cgroup may not have; that error is
// reported, not hidden. Cgroup attempts use cpu.weight instead.
func setBackground(pid int, background bool) error {
	prio := 0
	if background {
		prio = 19
	}
	return unix.Setpriority(unix.PRIO_PROCESS, pid, prio)
}

// procUsage is one process's anonymous and shared memory (the counting
// rule's anon+shmem; per-process kernel memory has no counter) and CPU.
func procUsage(pid int) (uint64, float64, error) {
	f, err := statFields(pid)
	if err != nil {
		return 0, 0, err
	}
	bytes, err := groupRSS(pid)
	if err != nil {
		return 0, 0, err
	}
	var ticks float64
	for _, i := range []int{11, 12, 13, 14} { // utime stime cutime cstime
		n, _ := strconv.ParseFloat(f[i], 64)
		ticks += n
	}
	return bytes, ticks / clockTicks, nil
}

// All live threads share one address space. After pthread_exit the leader
// still supplies group CPU ticks, but only a live sibling exposes the RSS.
func groupRSS(pid int) (uint64, error) {
	root := fmt.Sprintf("/proc/%d", pid)
	rss, err := taskRSS(root + "/status")
	if !errors.Is(err, syscall.ESRCH) {
		return rss, err
	}
	tasks, err := os.ReadDir(root + "/task")
	if os.IsNotExist(err) {
		return 0, syscall.ESRCH
	}
	if err != nil {
		return 0, err
	}
	leader := strconv.Itoa(pid)
	var failed error
	for _, task := range tasks {
		if task.Name() == leader {
			continue
		}
		rss, err := taskRSS(root + "/task/" + task.Name() + "/status")
		if err == nil {
			return rss, nil
		}
		if !errors.Is(err, syscall.ESRCH) {
			failed = err
		}
	}
	return 0, failed
}

func taskRSS(path string) (uint64, error) {
	file, err := os.Open(path)
	if err != nil {
		if os.IsNotExist(err) {
			return 0, syscall.ESRCH
		}
		return 0, err
	}
	defer file.Close()
	var bytes uint64
	seen := 0
	sc := bufio.NewScanner(file)
	for sc.Scan() {
		k, v, ok := strings.Cut(sc.Text(), ":")
		if ok && k == "State" {
			state := strings.TrimSpace(v)
			if strings.HasPrefix(state, "Z") || strings.HasPrefix(state, "X") {
				return 0, syscall.ESRCH
			}
		}
		if ok && (k == "RssAnon" || k == "RssShmem") {
			kb, _ := strconv.ParseUint(strings.TrimSuffix(strings.TrimSpace(v), " kB"), 10, 64)
			bytes += kb << 10
			seen++
		}
	}
	if err := sc.Err(); err != nil {
		return 0, err
	}
	if seen != 2 {
		return 0, fmt.Errorf("%s lacks RssAnon or RssShmem", path)
	}
	return bytes, nil
}

// clockTicks is USER_HZ, fixed at 100 by the kernel ABI on every
// architecture Linux reports through /proc.
const clockTicks = 100
