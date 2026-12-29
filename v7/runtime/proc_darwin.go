package runtime

import (
	"cmp"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"runtime"
	"slices"
	"strconv"
	"sync"
	"syscall"
	"time"
	"unsafe"

	"golang.org/x/sys/unix"

	"mycelium/v7/contract"
)

func processCapacityError(err error) bool {
	return errors.Is(err, syscall.EAGAIN) || errors.Is(err, syscall.EPROCLIM)
}

// Ask the kernel for this process's CodeDirectory hash. An upgrade can
// replace the executable at its installed path while we are running.
func supervisorCodeHash() (string, error) {
	const csOpsCDHash = 5
	var hash [20]byte
	_, _, errno := syscall.Syscall6(unix.SYS_CSOPS, uintptr(os.Getpid()), csOpsCDHash,
		uintptr(unsafe.Pointer(&hash[0])), uintptr(len(hash)), 0, 0)
	if errno != 0 {
		return "", errno
	}
	return hex.EncodeToString(hash[:]), nil
}

// procTable lists the user's processes from proc_listpids, which walks the
// kernel's process list itself. The kern.proc.uid sysctl leaves out a
// process just forked and not yet ready, and a kill that trusted it ended
// with that child still running once it was scheduled. Such a process is
// listed but answers no lookup, not even kern.proc.pid (which still answers
// for a zombie or an exiting process); it is returned as unready.
func procTable() ([]procInfo, error) {
	pids, err := listPids(procUIDOnly, uint32(os.Getuid()))
	if err != nil {
		return nil, err
	}
	return scanDarwinProcesses(pids, shortInfo, uniqueIDs, unix.Getsid), nil
}

func scanDarwinProcesses(pids []int, info func(int) (bsdShortInfo, error), identity func(int) (uniqueInfo, error), session func(int) (int, error)) []procInfo {
	out := make([]procInfo, 0, len(pids))
	for _, pid := range pids {
		b, err := info(pid)
		if err != nil {
			if _, err := unix.SysctlKinfoProc("kern.proc.pid", pid); err != nil {
				out = append(out, procInfo{pid: pid, unready: true}) // or reaped since the list was read: the next list drops it
			}
			continue // a zombie or exiting: never a member
		}
		// Capture identity before membership. A PID reused after this
		// lookup will fail the birth check at signal time.
		u, birthErr := identity(pid)
		sid, sessionErr := session(pid)
		if sessionErr != nil {
			sid = 0
		}
		if birthErr != nil || sessionErr != nil {
			out = append(out, procInfo{pid: pid, ppid: int(b.PPID), sid: sid, unready: true})
			continue
		}
		out = append(out, procInfo{pid: pid, ppid: int(b.PPID), sid: sid, birth: u.birth(), zombie: b.Status == 5})
	}
	return out
}

// listPids is proc_listpids(kind, arg).
func listPids(kind, arg uint32) ([]int, error) {
	for {
		n, _, errno := syscall.Syscall6(sysProcInfo, procInfoListPIDs, uintptr(kind), uintptr(arg), 0, 0, 0)
		if errno != 0 {
			return nil, errno
		}
		buf := make([]int32, n/4+64) // room for processes started since
		got, _, errno := syscall.Syscall6(sysProcInfo, procInfoListPIDs, uintptr(kind), uintptr(arg), 0, uintptr(unsafe.Pointer(&buf[0])), uintptr(len(buf)*4))
		if errno != 0 {
			return nil, errno
		}
		if int(got/4) == len(buf) {
			continue // filled: more started than the room left; list again
		}
		pids := make([]int, 0, got/4)
		for _, p := range buf[:got/4] {
			if p > 0 {
				pids = append(pids, int(p))
			}
		}
		return pids, nil
	}
}

// shortInfo reads a live process; a zombie, an exiting process and one not
// yet ready answer ESRCH.
func shortInfo(pid int) (bsdShortInfo, error) {
	var b bsdShortInfo
	_, _, errno := syscall.Syscall6(sysProcInfo, procInfoPIDInfo, uintptr(pid), pidShortBSDInfo, 0, uintptr(unsafe.Pointer(&b)), unsafe.Sizeof(b))
	if errno != 0 {
		return b, errno
	}
	return b, nil
}

// bsdShortInfo is struct proc_bsdshortinfo.
type bsdShortInfo struct {
	PID, PPID, PGID, Status uint32
	Comm                    [16]byte
	Flags                   uint32
	UID, GID, RUID, RGID    uint32
	SVUID, SVGID, _         uint32
}

// uniqueInfo is struct proc_uniqidentifierinfo. The kernel never reuses a
// unique ID.
type uniqueInfo struct {
	UUID      [16]byte
	Unique    uint64
	PUnique   uint64
	IDVersion int32
	_         uint32
	_, _      uint64
}

func (u uniqueInfo) birth() string { return strconv.FormatUint(u.Unique, 10) }

const (
	sysProcInfo       = 336 // SYS_proc_info
	procInfoListPIDs  = 1   // PROC_INFO_CALL_LISTPIDS
	procPgrpOnly      = 2   // PROC_PGRP_ONLY
	procUIDOnly       = 4   // PROC_UID_ONLY
	pidShortBSDInfo   = 13  // PROC_PIDT_SHORTBSDINFO
	procInfoPIDInfo   = 2   // PROC_INFO_CALL_PIDINFO
	procInfoPIDRusage = 9   // PROC_INFO_CALL_PIDRUSAGE
	pidUniqueInfo     = 17  // PROC_PIDUNIQIDENTIFIERINFO
	rusageInfoV4Flav  = 4
)

func uniqueIDs(pid int) (uniqueInfo, error) {
	var u uniqueInfo
	_, _, errno := syscall.Syscall6(sysProcInfo, procInfoPIDInfo, uintptr(pid), pidUniqueInfo, 0, uintptr(unsafe.Pointer(&u)), unsafe.Sizeof(u))
	if errno != 0 {
		return u, errno
	}
	return u, nil
}

// birthOf is the process's unique ID, its identity across PID reuse.
func birthOf(pid int) (string, error) {
	u, err := uniqueIDs(pid)
	if err != nil {
		return "", err
	}
	return u.birth(), nil
}

// sameProcess reports whether pid is alive and, when birth is set, is the
// same process that had that birth identity.
func sameProcess(pid int, birth string) (bool, error) {
	// kern.proc.pid answers an exited PID with no entry, which
	// SysctlKinfoProc reports as EIO: an adopted tree whose supervisor
	// already exited was refused instead of read from its exit record.
	b, err := unix.SysctlRaw("kern.proc.pid", pid)
	if err != nil {
		return false, err
	}
	if len(b) == 0 {
		return false, nil
	}
	if len(b) != unix.SizeofKinfoProc {
		return false, syscall.EIO
	}
	k := (*unix.KinfoProc)(unsafe.Pointer(&b[0]))
	if k.Proc.P_pid != int32(pid) || k.Proc.P_stat == 5 {
		return false, nil
	}
	if birth == "" {
		return true, nil
	}
	u, err := uniqueIDs(pid)
	if err == syscall.ESRCH {
		return false, nil
	}
	return err == nil && u.birth() == birth, err
}

// ReapInheritedChildren is currently only needed on Linux.
func ReapInheritedChildren() error { return nil }

func (r *launchMember) start() error { return r.cmd.Start() }
func (r *launchMember) release()     {}

// launchGroupExiting reports that every member of the group has exited or is
// exiting. The kernel no longer signals such a process, and it can't fork.
func launchGroupExiting(pgid int) bool {
	pids, err := listPids(procPgrpOnly, uint32(pgid))
	if err != nil || !slices.Contains(pids, pgid) {
		return false
	}
	for _, pid := range pids {
		k, err := unix.SysctlKinfoProc("kern.proc.pid", pid)
		if err == nil && k.Eproc.Pgid == int32(pgid) && k.Proc.P_flag&workingOnExit != 0 {
			continue
		}
		if alive, err := sameProcess(pid, ""); err != nil || alive {
			return false
		}
	}
	return true
}

// Darwin's killpg1 skips zombies and returns EPERM when it finds no
// signalable member. Keep the leader waitable to reserve the PGID and
// accept EPERM only for a group verifiably made up of zombies.
func launchGroupGone(pgid int, err error) bool {
	if err != syscall.EPERM {
		return err == syscall.ESRCH
	}
	pids, err := listPids(procPgrpOnly, uint32(pgid))
	if err != nil || !slices.Contains(pids, pgid) {
		return false
	}
	for _, pid := range pids {
		k, err := unix.SysctlKinfoProc("kern.proc.pid", pid)
		if err != nil || k.Eproc.Pgid != int32(pgid) || k.Proc.P_stat != 5 { // SZOMB
			return false
		}
	}
	// A live member could have forked before becoming a zombie during
	// the checks. Require the same group after observing every exit.
	after, err := listPids(procPgrpOnly, uint32(pgid))
	return err == nil && slices.Equal(pids, after)
}

// waitExit blocks until the process with this birth identity exits. It need
// not be our child (an adopted supervisor).
func waitExit(pid int, birth string) error {
	kq, err := unix.Kqueue()
	if err != nil {
		return err
	}
	defer unix.Close(kq)
	ev := unix.Kevent_t{Ident: uint64(pid), Filter: unix.EVFILT_PROC, Flags: unix.EV_ADD | unix.EV_ONESHOT, Fflags: unix.NOTE_EXIT}
	if _, err := unix.Kevent(kq, []unix.Kevent_t{ev}, nil, nil); err != nil {
		if err == syscall.ESRCH {
			return nil
		}
		return err
	}
	if alive, err := sameProcess(pid, birth); err != nil || !alive {
		return err
	}
	out := make([]unix.Kevent_t, 1)
	for {
		n, err := unix.Kevent(kq, nil, out, nil)
		if err == syscall.EINTR {
			continue
		}
		if err != nil || n > 0 {
			return err
		}
	}
}

const (
	prioDarwinProcess = 4      // PRIO_DARWIN_PROCESS
	prioDarwinBG      = 0x1000 // PRIO_DARWIN_BG: background band for CPU, I/O and GPU
)

// inBackground says whether setBackground put pid there (it reads
// PROC_FLAG_EXT_DARWINBG: getpriority only answers about its caller). What a
// process chose for itself is another flag, and nobody else can undo that.
func inBackground(pid int) (bool, error) {
	info, err := shortInfo(pid)
	return info.Flags&0x10000 != 0, err
}

func setBackground(pid int, background bool) error {
	prio := 0
	if background {
		prio = prioDarwinBG
	}
	return unix.Setpriority(prioDarwinProcess, pid, prio)
}

// rusageInfoV4 is struct rusage_info_v4 from <sys/resource.h>.
type rusageInfoV4 struct {
	UUID                      [16]byte
	UserTime, SystemTime      uint64
	PkgIdleWkups, InterruptWk uint64
	Pageins, WiredSize        uint64
	ResidentSize              uint64
	PhysFootprint             uint64
	ProcStartAbstime          uint64
	ProcExitAbstime           uint64
	ChildUser, ChildSystem    uint64
	ChildPkgIdle, ChildInt    uint64
	ChildPageins, ChildElapse uint64
	DiskRead, DiskWrite       uint64
	_                         [16]uint64 // CPU by class, energy and peaks
	Runnable                  uint64     // ready to run, or running
}

// timebase is the mach absolute tick rate rusage times are counted in.
var timebase = sync.OnceValues(func() (uint64, error) { return unix.SysctlUint64("hw.tbfrequency") })

// procUsage reads one process: phys_footprint (which counts Metal buffers
// and compressed pages one for one), CPU seconds and disk bytes.
const processCensusRetry = 0 // Darwin does not set procInfo.recent.

func sessionUsage(pid int, _ string) (usage, error) { return procUsage(pid) }

func procUsage(pid int) (usage, error) {
	hz, err := timebase()
	if err != nil {
		return usage{}, err
	}
	var ri rusageInfoV4
	_, _, errno := syscall.Syscall6(sysProcInfo, procInfoPIDRusage, uintptr(pid), rusageInfoV4Flav, 0, uintptr(unsafe.Pointer(&ri)), 0)
	if errno != 0 {
		return usage{}, errno
	}
	return usage{ram: ri.PhysFootprint, cpu: float64(ri.UserTime+ri.SystemTime) / float64(hz), runnable: float64(ri.Runnable) / float64(hz),
		disk: &contract.DiskUse{ReadBytes: ri.DiskRead, WriteBytes: ri.DiskWrite}}, nil
}

// processWaited is how long the process's threads have been ready to run while
// other work had the processors; 0 where that can't be read.
func processWaited(pid int) time.Duration {
	u, err := procUsage(pid)
	if err != nil {
		return 0
	}
	return time.Duration(max(0, u.runnable-u.cpu) * float64(time.Second))
}

// FastCores is how many cores this Mac has besides its efficiency cores. An M5
// Pro has two fast kinds and none of those.
func FastCores() float64 {
	levels, _ := unix.SysctlUint32("hw.nperflevels")
	fast := uint32(0)
	for i := range levels {
		if name, _ := unix.Sysctl(fmt.Sprintf("hw.perflevel%d.name", i)); name != "Efficiency" {
			n, _ := unix.SysctlUint32(fmt.Sprintf("hw.perflevel%d.logicalcpu", i))
			fast += n
		}
	}
	return cmp.Or(float64(fast), float64(runtime.NumCPU()))
}
