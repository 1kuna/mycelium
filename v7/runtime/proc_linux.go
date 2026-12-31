package runtime

import (
	"bufio"
	"bytes"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"strconv"
	"strings"
	"syscall"
	"time"

	"golang.org/x/sys/unix"

	"mycelium/v7/contract"
)

func processCapacityError(err error) bool { return errors.Is(err, syscall.EAGAIN) }

func supervisorCodeHash() (string, error) {
	exe, err := os.Open("/proc/self/exe")
	if err != nil {
		return "", err
	}
	defer exe.Close()
	hash := sha256.New()
	if _, err := io.Copy(hash, exe); err != nil {
		return "", err
	}
	return fmt.Sprintf("%x", hash.Sum(nil)), nil
}

// statFields parses /proc/PID/stat after the command name, which may hold
// spaces and parentheses. Field 3 (state) is index 0.
func statFields(pid int) ([]string, error) {
	return readStat(fmt.Sprintf("/proc/%d/stat", pid))
}

// readStat returns ESRCH itself for a process that is gone. One can exit
// before its file is opened (ENOENT) or between the open and the read (ESRCH).
func readStat(path string) ([]string, error) {
	data, err := os.ReadFile(path)
	return parseStat(data, err, path)
}

func parseStat(data []byte, err error, path string) ([]string, error) {
	if err != nil {
		if errors.Is(err, os.ErrNotExist) || errors.Is(err, syscall.ESRCH) {
			return nil, syscall.ESRCH
		}
		return nil, err
	}
	i := bytes.LastIndexByte(data, ')')
	if i < 0 {
		return nil, fmt.Errorf("malformed %s", path)
	}
	f := strings.Fields(string(data[i+1:]))
	if len(f) < 20 {
		return nil, fmt.Errorf("malformed %s", path)
	}
	return f, nil
}

// A leader can exit via pthread_exit while its siblings still fork.
// Field 20 counts the whole thread group, including the zombie leader.
func deadThreadGroup(f []string) bool {
	return (f[0] == "Z" || f[0] == "X") && f[17] == "1"
}

func procTable() ([]procInfo, error) {
	var boot unix.Timespec
	if err := unix.ClockGettime(unix.CLOCK_BOOTTIME, &boot); err != nil {
		return nil, err
	}
	firstTick := boot.Sec*clockTicks + boot.Nsec/(int64(time.Second)/clockTicks)
	entries, err := os.ReadDir("/proc")
	if err != nil {
		return nil, err
	}
	uid := os.Getuid()
	out := make([]procInfo, 0, len(entries))
	for _, e := range entries {
		pid, err := strconv.Atoi(e.Name())
		if err != nil {
			continue
		}
		if info, err := e.Info(); err != nil || int(info.Sys().(*syscall.Stat_t).Uid) != uid {
			continue
		}
		f, err := statFields(pid)
		if err != nil {
			continue // exited since the directory was read
		}
		ppid, _ := strconv.Atoi(f[1])
		sid, _ := strconv.Atoi(f[3])
		tick, err := strconv.ParseInt(f[19], 10, 64)
		if err != nil {
			return nil, fmt.Errorf("process %d start time: %w", pid, err)
		}
		out = append(out, procInfo{pid: pid, ppid: ppid, sid: sid, birth: f[19],
			zombie: deadThreadGroup(f), stopped: f[0] == "T", recent: tick >= firstTick})
	}
	return out, nil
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

func signalProcess(pid int, birth string, sig syscall.Signal) error {
	return signalMember(nil, pid, birth, sig)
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
	if g != nil {
		if member, err := stillMember(g, pid); err != nil || !member {
			return err
		}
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
	table, err := procTable()
	if err != nil {
		return err
	}
	children := make(map[int]inheritedChild)
	for _, p := range table {
		if p.ppid != os.Getpid() {
			continue
		}
		if p.zombie {
			// This also collects historical zombies whose custody is gone.
			reapChild(p.pid)
			continue
		}
		child := inheritedChild{birth: p.birth, reaped: make(chan struct{})}
		children[p.pid] = child
		go func() {
			reapChild(p.pid)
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

// Keep orphans under the supervisor even after setsid and a double fork.
func track() error {
	return unix.Prctl(unix.PR_SET_CHILD_SUBREAPER, 1, 0, 0, 0)
}

// Only the supervisor calls this, after waiting for its launcher. Its
// remaining children belong to this attempt. They cannot be reparented to
// the worker after supervisor exit, so collect them here. Wait4 gives an
// exact end condition even when a fork races the process table scan.
func reapOrphans(cooperative bool) error {
	for {
		pid, err := unix.Wait4(-1, nil, unix.WNOHANG, nil)
		switch {
		case err == unix.EINTR || pid > 0:
			continue
		case err == unix.ECHILD:
			return nil
		case err != nil:
			fmt.Fprintln(os.Stderr, "mycelium runtime: reap descendants:", err)
			time.Sleep(capPeriod)
			continue
		}
		if cooperative {
			g := newSessionGroup(os.Getpid(), nil)
			g.birth, err = birthOf(g.sid)
			if err != nil {
				return err
			}
			if err := waitForDeviceExit(g); err != nil {
				return err
			}
			continue // collect the exited children
		}
		// Wait4 found live children. Signal this generation together,
		// then collect it before checking for newly inherited children.
		// Only this loop reaps them, so the PIDs stay reserved.
		table, err := procTable()
		if err != nil {
			fmt.Fprintln(os.Stderr, "mycelium runtime: list descendants:", err)
			time.Sleep(capPeriod)
			continue
		}
		var children []int
		for _, child := range table {
			if child.ppid != os.Getpid() || child.zombie {
				continue
			}
			if err := signalProcess(child.pid, child.birth, syscall.SIGKILL); err != nil {
				return err
			}
			children = append(children, child.pid)
		}
		if len(children) == 0 {
			time.Sleep(capPeriod) // incomplete census or a child exiting during it
		}
		for _, pid := range children {
			reapChild(pid)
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
func launchGroupExiting(int) bool           { return false }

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

func inBackground(pid int) (bool, error) {
	priority, err := unix.Getpriority(unix.PRIO_PROCESS, pid)
	return priority == 1, err // the kernel's 20 - nice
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

// procUsage reads one process: anonymous and shared memory (the counting
// rule's anon+shmem; per-process kernel memory has no counter), CPU
// seconds, and disk bytes where the kernel lets this user see them.
func sessionUsage(pid int, birth string) (usage, error) {
	root, err := os.OpenRoot(fmt.Sprintf("/proc/%d", pid))
	if errors.Is(err, os.ErrNotExist) || errors.Is(err, syscall.ESRCH) {
		return usage{}, syscall.ESRCH
	}
	if err != nil {
		return usage{}, err
	}
	defer root.Close()
	u, err := readProcUsage(root, pid, birth)
	if errors.Is(err, syscall.EAGAIN) {
		// The address space can disappear before /proc reports exit, or a
		// sibling may replace the last listed thread. Retry this same
		// incarnation so short-lived forks don't spoil the entire census.
		time.Sleep(time.Millisecond)
		return readProcUsage(root, pid, birth)
	}
	return u, err
}

// An open proc directory names this incarnation even if its PID is reused.
func readProcUsage(root *os.Root, pid int, birth string) (usage, error) {
	data, err := root.ReadFile("stat")
	f, err := parseStat(data, err, root.Name()+"/stat")
	if err != nil {
		return usage{}, err
	}
	if f[19] != birth || deadThreadGroup(f) {
		return usage{}, syscall.ESRCH
	}
	bytes, err := groupRSS(root, pid)
	if err != nil {
		return usage{}, err
	}
	var ticks float64
	for _, i := range []int{11, 12, 13, 14} { // utime stime cutime cstime
		n, _ := strconv.ParseFloat(f[i], 64)
		ticks += n
	}
	u := usage{ram: bytes, cpu: ticks / clockTicks}
	if counts, err := root.ReadFile("io"); err == nil {
		u.disk = &contract.DiskUse{}
		for line := range strings.Lines(string(counts)) {
			k, v, _ := strings.Cut(strings.TrimSpace(line), ": ")
			n, _ := strconv.ParseUint(v, 10, 64)
			switch k {
			case "read_bytes":
				u.disk.ReadBytes = n
			case "write_bytes":
				u.disk.WriteBytes = n
			}
		}
	}
	return u, nil
}

// All live threads share one address space. After pthread_exit the leader
// still supplies group CPU ticks, but only a live sibling exposes the RSS.
func groupRSS(root *os.Root, pid int) (uint64, error) {
	rss, err := taskRSS(root.Open("status"))
	if !errors.Is(err, syscall.ESRCH) {
		return rss, err
	}
	tasks, err := readProcTasks(root.FS())
	if err != nil {
		return 0, err
	}
	leader := strconv.Itoa(pid)
	var failed error
	for _, task := range tasks {
		if task.Name() == leader {
			continue
		}
		rss, err := taskRSS(root.Open("task/" + task.Name() + "/status"))
		if err == nil {
			return rss, nil
		}
		if !errors.Is(err, syscall.ESRCH) {
			failed = err
		}
	}
	if failed != nil {
		return 0, failed
	}
	// Every listed task lost its address space. A sibling can have forked
	// another thread after the listing. Never interpret this as zero RAM.
	data, err := root.ReadFile("stat")
	f, err := parseStat(data, err, root.Name()+"/stat")
	if err == nil && deadThreadGroup(f) {
		err = syscall.ESRCH
	}
	if err != nil {
		return 0, err
	}
	if f[17] == "1" {
		// The only task may have dropped its memory before appearing
		// as a zombie. With no sibling left, its status is enough.
		return taskRSS(root.Open("status"))
	}
	return 0, fmt.Errorf("memory for process %d (%s threads): %w", pid, f[17], syscall.EAGAIN)
}

func readProcTasks(proc fs.FS) ([]fs.DirEntry, error) {
	tasks, err := fs.ReadDir(proc, "task")
	if errors.Is(err, os.ErrNotExist) || errors.Is(err, syscall.ESRCH) {
		return nil, syscall.ESRCH
	}
	return tasks, err
}

func taskRSS(file *os.File, err error) (uint64, error) {
	if err != nil {
		if errors.Is(err, os.ErrNotExist) || errors.Is(err, syscall.ESRCH) {
			return 0, syscall.ESRCH
		}
		return 0, err
	}
	defer file.Close()
	var bytes uint64
	seen := 0
	var hasRSS, complete bool
	sc := bufio.NewScanner(file)
	for sc.Scan() {
		k, v, ok := strings.Cut(sc.Text(), ":")
		if !ok {
			continue
		}
		switch k {
		case "State":
			state := strings.TrimSpace(v)
			if strings.HasPrefix(state, "Z") || strings.HasPrefix(state, "X") {
				return 0, syscall.ESRCH
			}
		case "VmRSS":
			hasRSS = true
		case "RssAnon", "RssShmem":
			kb, _ := strconv.ParseUint(strings.TrimSuffix(strings.TrimSpace(v), " kB"), 10, 64)
			bytes += kb << 10
			seen++
		case "nonvoluntary_ctxt_switches":
			complete = true
		}
	}
	if err := sc.Err(); errors.Is(err, os.ErrNotExist) || errors.Is(err, syscall.ESRCH) {
		return 0, syscall.ESRCH
	} else if err != nil {
		return 0, err
	}
	// Linux drops the address space before reporting an exiting task as a
	// zombie. Without an address space, status omits both RSS fields.
	if seen == 0 && !hasRSS && complete {
		return 0, syscall.ESRCH
	}
	if seen != 2 {
		return 0, fmt.Errorf("%s lacks RssAnon or RssShmem", file.Name())
	}
	return bytes, nil
}

// clockTicks is USER_HZ, fixed at 100 by the kernel ABI on every
// architecture Linux reports through /proc.
const clockTicks = 100

const processCensusRetry = time.Second / clockTicks

// processWaited is how long the process's first thread has been ready to run
// while other work had the processors; 0 where that can't be read.
func processWaited(pid int) time.Duration {
	t, _ := readTaskTime(pid)
	return time.Duration(t.waited)
}

func readTaskTime(tid int) (t taskTime, ok bool) {
	data, _ := os.ReadFile(fmt.Sprintf("/proc/%d/schedstat", tid)) // nanoseconds run, waited, and turns
	_, err := fmt.Sscan(string(data), &t.ran, &t.waited)
	return t, err == nil
}

// FastCores is 0: each job has its share of the processors for good.
func FastCores() float64 { return 0 }
