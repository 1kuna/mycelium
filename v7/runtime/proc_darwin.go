package runtime

import (
	"os"
	"strconv"
	"sync"
	"syscall"
	"unsafe"

	"golang.org/x/sys/unix"
)

func procTable() ([]procInfo, error) {
	procs, err := unix.SysctlKinfoProcSlice("kern.proc.uid", os.Getuid())
	if err != nil {
		return nil, err
	}
	out := make([]procInfo, 0, len(procs))
	for _, k := range procs {
		pid := int(k.Proc.P_pid)
		sid, err := unix.Getsid(pid)
		if err != nil || pid <= 0 {
			continue // exited since the table was read
		}
		u, err := uniqueIDs(pid)
		if err != nil {
			continue
		}
		out = append(out, procInfo{pid: pid, ppid: int(k.Eproc.Ppid), sid: sid, birth: u.birth(), parent: u.parent(), zombie: k.Proc.P_stat == 5})
	}
	return out, nil
}

// uniqueInfo is struct proc_uniqidentifierinfo. The kernel never reuses a
// unique ID, and a child keeps its parent's unique ID when it is reparented,
// so ancestry survives setsid and the parent's exit.
type uniqueInfo struct {
	UUID      [16]byte
	Unique    uint64
	PUnique   uint64
	IDVersion int32
	_         uint32
	_, _      uint64
}

func (u uniqueInfo) birth() string  { return strconv.FormatUint(u.Unique, 10) }
func (u uniqueInfo) parent() string { return strconv.FormatUint(u.PUnique, 10) }

const (
	sysProcInfo       = 336 // SYS_proc_info
	procInfoPIDInfo   = 2   // PROC_INFO_CALL_PIDINFO
	procInfoPIDRusage = 9   // PROC_INFO_CALL_PIDRUSAGE
	pidUniqueInfo     = 17  // PROC_PIDUNIQIDENTIFIERINFO
	rusageInfoV2Flav  = 2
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

func setBackground(pid int, background bool) error {
	prio := 0
	if background {
		prio = prioDarwinBG
	}
	return unix.Setpriority(prioDarwinProcess, pid, prio)
}

// rusageInfoV2 is struct rusage_info_v2 from <sys/resource.h>.
type rusageInfoV2 struct {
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
}

// timebase is the mach absolute tick rate rusage times are counted in.
var timebase = sync.OnceValues(func() (uint64, error) { return unix.SysctlUint64("hw.tbfrequency") })

// procUsage is one process's phys_footprint (which counts Metal buffers and
// compressed pages one for one) and CPU seconds.
func procUsage(pid int) (uint64, float64, error) {
	hz, err := timebase()
	if err != nil {
		return 0, 0, err
	}
	var ri rusageInfoV2
	_, _, errno := syscall.Syscall6(sysProcInfo, procInfoPIDRusage, uintptr(pid), rusageInfoV2Flav, 0, uintptr(unsafe.Pointer(&ri)), 0)
	if errno != 0 {
		return 0, 0, errno
	}
	return ri.PhysFootprint, float64(ri.UserTime+ri.SystemTime) / float64(hz), nil
}
