package runtime

import (
	"errors"
	"fmt"
	goruntime "runtime"
	"slices"
	"unsafe"

	"golang.org/x/sys/unix"
)

const landlockCacheABI = 3 // first ABI that restricts truncation

func landlockABI() int {
	abi, _, errno := unix.Syscall(unix.SYS_LANDLOCK_CREATE_RULESET, 0, 0, unix.LANDLOCK_CREATE_RULESET_VERSION)
	if errno != 0 {
		return 0
	}
	return int(abi)
}

// fsRights is every filesystem right the running kernel's ABI handles.
func fsRights(abi int) uint64 {
	r := uint64(unix.LANDLOCK_ACCESS_FS_MAKE_SYM<<1 - 1) // ABI 1: execute .. make_sym
	if abi >= 2 {
		r |= unix.LANDLOCK_ACCESS_FS_REFER
	}
	if abi >= 3 {
		r |= unix.LANDLOCK_ACCESS_FS_TRUNCATE
	}
	if abi >= 5 {
		r |= unix.LANDLOCK_ACCESS_FS_IOCTL_DEV
	}
	return r
}

const (
	fileRights = unix.LANDLOCK_ACCESS_FS_EXECUTE | unix.LANDLOCK_ACCESS_FS_WRITE_FILE | unix.LANDLOCK_ACCESS_FS_READ_FILE |
		unix.LANDLOCK_ACCESS_FS_TRUNCATE | unix.LANDLOCK_ACCESS_FS_IOCTL_DEV
	readRights = unix.LANDLOCK_ACCESS_FS_EXECUTE | unix.LANDLOCK_ACCESS_FS_READ_FILE | unix.LANDLOCK_ACCESS_FS_READ_DIR
)

// devBasics are the device nodes every program expects.
var devBasics = []string{"/dev/null", "/dev/zero", "/dev/full", "/dev/random", "/dev/urandom", "/dev/tty", "/dev/pts", "/dev/shm"}

// restrictSelf applies the policy to this thread and what it executes.
// Sandboxed work may read and execute its read roots and write only its
// own folders; plain work may read everything except the hidden paths.
// Offline sandboxed work may not open network sockets.
func restrictSelf(pol policy) error {
	goruntime.LockOSThread() // never unlocked: this thread execs the launcher
	if err := unix.Prctl(unix.PR_SET_NO_NEW_PRIVS, 1, 0, 0, 0); err != nil {
		return err
	}
	abi := landlockABI()
	if abi < 1 {
		return errors.New("Landlock unavailable")
	}
	handled := fsRights(abi)
	type rule struct {
		path   string
		access uint64
	}
	var rules []rule
	if pol.Sandbox {
		for _, g := range excludeHidden(append(append([]string{}, pol.Read...), "/proc"), pol.Hide) {
			rules = append(rules, rule{g, readRights})
		}
		for _, p := range append(append(append([]string{}, pol.Write...), devBasics...), pol.Nodes...) {
			rules = append(rules, rule{p, handled})
		}
	} else {
		handled = unix.LANDLOCK_ACCESS_FS_READ_FILE | unix.LANDLOCK_ACCESS_FS_READ_DIR
		if abi >= 2 {
			// Landlock refuses moving a file between folders (EXDEV) unless
			// a rule grants REFER, whatever the ruleset handles; package
			// managers do it all the time.
			handled |= unix.LANDLOCK_ACCESS_FS_REFER
		}
		for _, g := range excludeHidden([]string{"/"}, pol.Hide) {
			rules = append(rules, rule{g, handled})
		}
		if len(pol.ManagedReadOnly) > 0 && abi >= landlockCacheABI {
			// Landlock protects contents and directory entries, including
			// truncate since ABI 3. It does not mediate chmod, chown,
			// timestamps or extended attributes.
			writes := fsRights(abi) &^ (readRights | unix.LANDLOCK_ACCESS_FS_IOCTL_DEV | unix.LANDLOCK_ACCESS_FS_REFER)
			handled |= writes
			for _, g := range excludeHidden([]string{"/"}, pol.ManagedReadOnly) {
				path := canonical(g)
				if !slices.ContainsFunc(pol.ManagedReadOnly, func(root string) bool {
					return within(root, path) || within(path, root)
				}) {
					rules = append(rules, rule{path, writes})
				}
			}
		}
	}
	attr := unix.LandlockRulesetAttr{Access_fs: handled}
	fd, _, errno := unix.Syscall(unix.SYS_LANDLOCK_CREATE_RULESET, uintptr(unsafe.Pointer(&attr)), unsafe.Sizeof(attr), 0)
	if errno != 0 {
		return errno
	}
	defer unix.Close(int(fd))
	for _, r := range rules {
		pathFD, err := unix.Open(r.path, unix.O_PATH|unix.O_CLOEXEC, 0)
		if err != nil {
			continue // absent here (an optional system root)
		}
		access := r.access & handled
		var st unix.Stat_t
		if unix.Fstat(pathFD, &st) == nil && st.Mode&unix.S_IFMT != unix.S_IFDIR {
			access &= fileRights
		}
		beneath := unix.LandlockPathBeneathAttr{Allowed_access: access, Parent_fd: int32(pathFD)}
		_, _, errno := unix.Syscall6(unix.SYS_LANDLOCK_ADD_RULE, fd, unix.LANDLOCK_RULE_PATH_BENEATH, uintptr(unsafe.Pointer(&beneath)), 0, 0, 0)
		unix.Close(pathFD)
		if errno != 0 {
			return fmt.Errorf("rule for %s: %w", r.path, errno)
		}
	}
	if _, _, errno := unix.Syscall(unix.SYS_LANDLOCK_RESTRICT_SELF, fd, 0, 0); errno != 0 {
		return errno
	}
	if pol.Sandbox && !pol.Network {
		return denyNetworkSockets()
	}
	return nil
}

// denyNetworkSockets installs a seccomp filter refusing IPv4, IPv6 and
// packet sockets and io_uring (which can open sockets without socket(2)).
// Unix sockets and socket pairs stay.
func denyNetworkSockets() error {
	var arch uint32
	switch goruntime.GOARCH {
	case "amd64":
		arch = unix.AUDIT_ARCH_X86_64
	case "arm64":
		arch = unix.AUDIT_ARCH_AARCH64
	default:
		return fmt.Errorf("no seccomp filter for %s", goruntime.GOARCH)
	}
	const (
		ld    = unix.BPF_LD | unix.BPF_W | unix.BPF_ABS
		jeq   = unix.BPF_JMP | unix.BPF_JEQ | unix.BPF_K
		jge   = unix.BPF_JMP | unix.BPF_JGE | unix.BPF_K
		ret   = unix.BPF_RET | unix.BPF_K
		allow = 0x7fff0000 // SECCOMP_RET_ALLOW
		deny  = unix.SECCOMP_RET_ERRNO | uint32(unix.EACCES)
	)
	f := func(code uint16, k uint32, jt, jf uint8) unix.SockFilter {
		return unix.SockFilter{Code: code, K: k, Jt: jt, Jf: jf}
	}
	prog := []unix.SockFilter{
		f(ld, 4, 0, 0), // seccomp_data.arch
		f(jeq, arch, 1, 0),
		f(ret, deny, 0, 0),
		f(ld, 0, 0, 0),           // seccomp_data.nr
		f(jge, 0x40000000, 0, 1), // x32 syscalls on amd64
		f(ret, deny, 0, 0),       //
		f(jeq, unix.SYS_IO_URING_SETUP, 0, 1),
		f(ret, deny, 0, 0),
		f(jeq, unix.SYS_SOCKET, 0, 5),
		f(ld, 16, 0, 0), // args[0], the address family
		f(jeq, unix.AF_INET, 2, 0),
		f(jeq, unix.AF_INET6, 1, 0),
		f(jeq, unix.AF_PACKET, 0, 1),
		f(ret, deny, 0, 0),
		f(ret, allow, 0, 0),
	}
	fprog := unix.SockFprog{Len: uint16(len(prog)), Filter: &prog[0]}
	return unix.Prctl(unix.PR_SET_SECCOMP, unix.SECCOMP_MODE_FILTER, uintptr(unsafe.Pointer(&fprog)), 0, 0)
}
