package runtime

/*
#include <libproc.h>
#include <sys/acl.h>
#include <sys/proc.h>
#include <sys/stat.h>
#include <sys/wait.h>
#include <errno.h>
#include <fcntl.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
int sandbox_check(pid_t pid, const char *operation, int type, ...);

// myce_denies reports whether pid's sandbox denies looking up the global
// name: 1 denied, 0 allowed. SANDBOX_FILTER_GLOBAL_NAME is 2;
// SANDBOX_CHECK_NO_REPORT keeps the check out of the sandbox log.
static int myce_denies(pid_t pid, const char *name) {
	return sandbox_check(pid, "mach-lookup", 2 | 0x40000000, name);
}

static int myce_cwd(pid_t pid, char *path, size_t len) {
	struct proc_vnodepathinfo info;
	if (proc_pidinfo(pid, PROC_PIDVNODEPATHINFO, 0, &info, sizeof(info)) != sizeof(info)) {
		return 0;
	}
	strlcpy(path, info.pvi_cdir.vip_path, len);
	return 1;
}
// Only deny ACEs can coexist with an owner-only POSIX privacy barrier.
// Treat unknown ACL metadata as an unproven barrier.
static int myce_same_acl_file(struct stat *st, dev_t dev, ino_t ino, mode_t mode, uid_t uid) {
	return st->st_dev == dev && st->st_ino == ino && st->st_mode == mode && st->st_uid == uid;
}

static int myce_acl_cannot_grant(const char *path, dev_t dev, ino_t ino, mode_t mode, uid_t uid) {
	int fd = open(path, O_EVTONLY | O_CLOEXEC);
	if (fd < 0) return 0;
	struct stat st;
	if (fstat(fd, &st) != 0 || !myce_same_acl_file(&st, dev, ino, mode, uid)) {
		close(fd);
		return 0;
	}
	acl_t acl = acl_get_fd_np(fd, ACL_TYPE_EXTENDED);
	int safe = 0;
	if (acl == NULL) {
		// macOS can return ENOENT for an existing file with no ACL.
		safe = errno == ENOATTR || errno == ENOENT;
	} else {
		acl_entry_t entry;
		int id = ACL_FIRST_ENTRY;
		for (;;) {
			if (acl_get_entry(acl, id, &entry) != 0) {
				safe = errno == EINVAL; // end of the ACL returned by the kernel
				break;
			}
			acl_tag_t tag;
			if (acl_get_tag_type(entry, &tag) != 0 || tag != ACL_EXTENDED_DENY) break;
			id = ACL_NEXT_ENTRY;
		}
		acl_free(acl);
	}
	safe = safe && stat(path, &st) == 0 && myce_same_acl_file(&st, dev, ino, mode, uid);
	close(fd);
	return safe;
}
*/
import "C"

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"unsafe"

	"mycelium/v7/contract"
)

const sandboxExec = "/usr/bin/sandbox-exec"
const workingOnExit = C.P_WEXIT

// NOTE_EXIT can arrive while Darwin is still making the child waitable.
// Keep the leader unreaped to reserve its PID through the last group signal.
func (r *launchMember) observe() error {
	var info C.siginfo_t
	for {
		result, err := C.waitid(C.P_PID, C.id_t(r.cmd.Process.Pid), &info, C.WEXITED|C.WNOWAIT)
		if result == 0 {
			switch info.si_code {
			case C.CLD_EXITED, C.CLD_KILLED, C.CLD_DUMPED:
				return nil
			}
			// Darwin can report CLD_STOPPED even with only WEXITED set.
			// WNOWAIT preserves that event. Block on NOTE_EXIT before
			// confirming waitability, so a frozen job stays frozen.
			if err := waitExit(r.cmd.Process.Pid, ""); err != nil {
				return err
			}
			continue
		}
		if err != syscall.EINTR {
			return err
		}
	}
}

func darwinProcessPath(pid int) string {
	var name [C.PROC_PIDPATHINFO_MAXSIZE]C.char
	if C.proc_pidpath(C.int(pid), unsafe.Pointer(&name[0]), C.uint(len(name))) <= 0 {
		return ""
	}
	return C.GoString(&name[0])
}

func darwinACLCannotGrant(path string, info os.FileInfo) bool {
	name := C.CString(path)
	defer C.free(unsafe.Pointer(name))
	st := info.Sys().(*syscall.Stat_t)
	return C.myce_acl_cannot_grant(name, C.dev_t(st.Dev), C.ino_t(st.Ino), C.mode_t(st.Mode), C.uid_t(st.Uid)) != 0
}

func mountEnvironment([]string, bool) error {
	return fmt.Errorf("runtime: environment overlays require Linux")
}

func openEnvironmentOverlay([]string) error {
	return fmt.Errorf("runtime: environment overlays require Linux")
}

// darwinHost groups attempts by session and confines them with Seatbelt.
// macOS has no kernel memory containment: the RAM pool is uncontained and
// the opt-in cap is enforced from readings.
type darwinHost struct {
	installed    bool
	cacheRoot    string
	entryParents []string
}

func newHost(cfg Config) (host, error) {
	if _, err := os.Stat(sandboxExec); err != nil {
		return nil, fmt.Errorf("runtime: Seatbelt unavailable: %w", err)
	}
	return darwinHost{installed: cfg.Installed, cacheRoot: canonical(cfg.EnvironmentCache),
		entryParents: canonicalAll(cfg.EnvironmentEntryParents)}, nil
}

// WorkerSlice: macOS has no cgroups.
func WorkerSlice(string) string { return "" }

func detectSandboxes() []string {
	if _, err := os.Stat(sandboxExec); err != nil {
		return nil
	}
	return []string{"seatbelt"}
}

func (h darwinHost) admit(p *plan) error {
	if h.installed && !p.Policy.Sandbox && p.Policy.PlainPayload && h.cacheProtected() {
		pool, err := darwinPool()
		if err != nil {
			return err
		}
		if pool != nil {
			for _, path := range p.Policy.ReadOnly {
				if within(canonical(p.Dirs.Root), path) {
					continue // private environment protected while preparing the attempt UID
				}
				if h.cacheRoot == "" || !within(h.cacheRoot, path) {
					return errors.New("plain macOS job read-only root is outside the attempt and protected environment cache")
				}
			}
			p.Policy.Enforcer = "darwin-uid"
			home, err := os.UserHomeDir()
			if err != nil {
				return err
			}
			darwinAdjustJobEnvironment(p, home)
			return nil
		}
	}
	p.Policy.Enforcer, p.Policy.Tool = "seatbelt", sandboxExec
	id := p.Container.ID
	if id == "" {
		b := make([]byte, 16)
		rand.Read(b)
		id = hex.EncodeToString(b)
	}
	p.Policy.Mark = markPrefix + id
	if p.Policy.Sandbox {
		home, err := os.UserHomeDir()
		if err != nil {
			return fmt.Errorf("runtime: the home folder Seatbelt protects: %w", err)
		}
		p.Policy.Home = canonical(home)
	}
	return nil
}

func (h darwinHost) cacheProtected() bool {
	if h.cacheRoot == "" {
		return true
	}
	_, err := os.Stat(filepath.Join(h.cacheRoot, darwinCacheACLStamp))
	return err == nil
}

func (h darwinHost) publishedCacheRead(path string) bool {
	if h.cacheRoot == "" {
		return false
	}
	return within(filepath.Join(h.cacheRoot, "python"), path) ||
		slices.ContainsFunc(h.entryParents, func(parent string) bool {
			return path != parent && within(parent, path)
		})
}

func (darwinHost) renumbers(bool) bool { return false }

func (darwinHost) protectsPublicImages() bool { return true }

type computeMemory struct{}

func readComputeMemory(context.Context) computeMemory { return computeMemory{} }

func setOOMScore(int) error { return nil }

func (darwinHost) devices(*plan, []int, computeMemory) (deviceUsage, error) {
	return deviceUsage{}, nil // unified: phys_footprint already counts Metal memory
}

func (h darwinHost) newGroup(p *plan) (group, *syscall.SysProcAttr, error) {
	if p.Policy.Enforcer == "darwin-uid" {
		pool, err := darwinPool()
		if err != nil {
			return nil, nil, err
		}
		if pool == nil {
			return nil, nil, errors.New("plain macOS job pool is no longer provisioned")
		}
		err = h.prepJobDirectories(p, pool)
		g := newDarwinUIDGroup(0, p)
		if err != nil {
			if p.Policy.JobUID != 0 {
				g.close()
			}
			return nil, nil, err
		}
		return g, &syscall.SysProcAttr{Setsid: true}, nil
	}
	return newSessionGroup(0, markedBy(p.Policy.Mark)), &syscall.SysProcAttr{Setsid: true}, nil
}

func (darwinHost) openGroup(c contract.Custody, p *plan) (group, error) {
	if p.Policy.Enforcer == "darwin-uid" {
		g := newDarwinUIDGroup(c.Leader, p)
		if c.Group != g.id() {
			return nil, fmt.Errorf("runtime: custody doesn't match the plain job identity")
		}
		g.birth = c.Birth
		return g, nil
	}
	sid, ok := strings.CutPrefix(c.Group, "session:")
	n, err := strconv.Atoi(sid)
	if !ok || err != nil || n != c.Leader {
		return nil, fmt.Errorf("runtime: custody group %q is not this attempt's session", c.Group)
	}
	g := newSessionGroup(n, markedBy(p.Policy.Mark))
	g.birth = c.Birth
	return g, nil
}

const markPrefix = "mycelium.attempt."

// EmptyContainer waits until no process carries the attempt's Seatbelt mark
// and no supervisor can start another, killing marked ones if asked.
func (r *Runner) EmptyContainer(ctx context.Context, c contract.Container, kill bool) error {
	marked := markedBy(markPrefix + c.ID)
	return awaitLease(ctx, c.Root, func() (bool, error) {
		table, err := procTable()
		if err != nil {
			return false, err
		}
		empty := true
		for _, p := range table {
			if p.zombie {
				continue
			}
			if p.unready {
				empty = false
				continue
			}
			member, sure := marked(p.pid)
			if !sure {
				empty = false
			}
			if member {
				empty = false
			}
			if member && kill {
				if err := signalProcess(p.pid, p.birth, syscall.SIGKILL); err != nil {
					return false, custodyError(err)
				}
			}
		}
		return empty, nil
	})
}

// The supervisor writes its final exit only after the launcher can no
// longer start descendants. Check its working directory for the supervisor
// itself and the inherited Seatbelt mark for escaped descendants.
func (r *Runner) LegacyQualificationExited(ctx context.Context, root string) bool {
	_, mark, err := legacyQualificationPlan(root)
	if errors.Is(err, os.ErrNotExist) {
		return true // Start writes the plan before creating the supervisor
	}
	if err != nil || mark == "" {
		return false
	}
	data, err := os.ReadFile(exitPath(root))
	var exit exitRecord
	if err != nil || json.Unmarshal(data, &exit) != nil || exit.Pending || exit.At.IsZero() {
		return false
	}
	root, err = filepath.EvalSymlinks(root)
	if err != nil {
		return false
	}
	checked := markedBy(mark)
	pids, err := listPids(procUIDOnly, uint32(os.Getuid()))
	if err != nil {
		return false
	}
	for _, pid := range pids {
		if ctx.Err() != nil {
			return false
		}
		if err := checkLegacyProcess(pid, root, checked); err != nil {
			return false
		}
	}
	return true
}

func checkLegacyProcess(pid int, root string, marked func(int) (bool, bool)) error {
	var cwd [C.MAXPATHLEN]C.char
	if C.myce_cwd(C.pid_t(pid), &cwd[0], C.size_t(len(cwd))) == 0 {
		if alive, err := sameProcess(pid, ""); err != nil || alive {
			return errors.New("legacy qualification process inspection is incomplete")
		}
		return nil
	}
	if C.GoString(&cwd[0]) == root {
		return errors.New("legacy qualification directory is still in use")
	}
	if member, sure := marked(pid); member || !sure {
		return errors.New("legacy qualification process may still be running")
	}
	return nil
}

// markedBy finds the attempt's processes by its Seatbelt mark. The profile
// survives fork, exec and setsid and can't be removed, so a process that
// left the session through a parent that lived too briefly to be seen still
// carries it. Its profile denies the mark and allows the control name; any
// other live process allows both or, in a deny-by-default sandbox (App
// Sandbox, another attempt's tighter profile), denies both. A process
// exiting or gone also reads as denying both, so that answer stands only
// when the process is still live after it; otherwise the check is unsure.
// A plan from before marks has none.
func markedBy(mark string) func(pid int) (member, sure bool) {
	if mark == "" {
		return nil
	}
	name, control := []byte(mark+"\x00"), []byte(mark+".control\x00")
	denies := func(pid int, s []byte) bool {
		return C.myce_denies(C.pid_t(pid), (*C.char)(unsafe.Pointer(&s[0]))) == 1
	}
	return func(pid int) (bool, bool) {
		n, c := denies(pid, name), denies(pid, control)
		if n && c {
			_, err := shortInfo(pid)
			return false, err == nil
		}
		return n, true
	}
}

func systemRoots(bool) []string { return nil } // Seatbelt starts from allow-default

func buildSystemRoots() []string {
	return []string{"/System", "/usr", "/bin", "/sbin", "/dev/null", "/dev/zero", "/dev/urandom", "/dev/random",
		"/private/etc/ssl", "/private/etc/hosts", "/private/etc/resolv.conf", "/private/etc/localtime",
		"/private/etc/protocols", "/private/etc/services",
		"/Library/Developer/CommandLineTools", "/Applications/Xcode.app/Contents/Developer",
		"/Applications/Xcode.app/Contents/Frameworks", "/Applications/Xcode.app/Contents/SharedFrameworks"}
}

// confineArgv wraps every launcher in Seatbelt to protect credentials and
// mark attempt descendants. The profile survives fork and exec, and macOS
// won't apply a second profile inside it.
func confineArgv(p *plan, launcher []string) ([]string, error) {
	if p.Policy.Enforcer == "darwin-uid" {
		u, err := darwinJobAccount(p.Policy.JobUID)
		if err != nil {
			return nil, fmt.Errorf("runtime: launcher job identity no longer matches: %w", err)
		}
		if p.Policy.JobUser != u.Username {
			return nil, fmt.Errorf("runtime: launcher job name no longer matches custody")
		}
		launcher[2] = "launch-under-job-uid"
		return darwinSudo("#"+u.Uid, launcher...).Args, nil
	}
	return append([]string{p.Policy.Tool, "-p", seatbeltProfile(p.Policy)}, launcher...), nil
}

// seatbeltProfile renders the policy. Plain commands keep the default allow
// and lose only the hidden paths. Sandboxed work also loses writes outside
// its folders in the system and user roots, reads of user data it was not
// granted, signals outside its sandbox, Unix sockets, and the network except
// its own loopback sidecar ports unless it needs the network.
func seatbeltProfile(pol policy) string {
	var b strings.Builder
	b.WriteString("(version 1)\n(allow default)\n")
	if pol.Mark != "" {
		fmt.Fprintf(&b, "(deny mach-lookup (global-name %s))\n", strconv.Quote(pol.Mark))
	}
	for _, path := range pol.ReadOnly {
		fmt.Fprintf(&b, "(deny file-write* (subpath %s))\n", strconv.Quote(path))
	}
	any := func(op string, paths []string) string {
		var s strings.Builder
		s.WriteString("(require-any")
		for _, p := range paths {
			fmt.Fprintf(&s, " (%s %s)", op, strconv.Quote(p))
		}
		s.WriteString(")")
		return s.String()
	}
	if pol.Sandbox {
		home := pol.Home
		granted := slices.Concat(pol.Write, pol.Read, pol.InputPaths)
		protected := []string{home, "/Users", "/Volumes", "/System", "/Library", "/Applications", "/usr", "/bin", "/sbin", "/opt", "/private/etc"}
		if pol.StateRoot != "" {
			protected = append(protected, pol.StateRoot)
		}
		fmt.Fprintf(&b, "(deny file-write* (require-all %s (require-not %s)))\n", any("subpath", protected), any("subpath", pol.Write))
		fmt.Fprintf(&b, "(deny file-read-data (require-all %s (require-not %s)))\n", any("subpath", []string{home, "/Users", "/Volumes"}), any("subpath", granted))
		b.WriteString("(deny signal (require-not (target same-sandbox)))\n")
		if pol.IsolatedBuild {
			// DNS on Darwin goes through this system-owned local socket.
			b.WriteString("(deny network-outbound (require-all (remote unix-socket) (require-not (literal \"/private/var/run/mDNSResponder\"))))\n")
			// dyld opens the root directory when loading the launcher.
			fmt.Fprintf(&b, "(deny file-read-data (require-not (require-any (literal \"/\") %s)))\n", any("subpath", granted))
			fmt.Fprintf(&b, "(deny file-write* (require-not %s))\n", any("subpath", append(slices.Clone(pol.Write), "/dev/null")))
		} else {
			b.WriteString("(deny network-outbound (remote unix-socket))\n")
		}
		if !pol.Network {
			var ports []string
			for _, p := range pol.Ports {
				ports = append(ports, "localhost:"+strconv.Itoa(p))
			}
			if len(ports) == 0 {
				b.WriteString("(deny network*)\n")
			} else {
				fmt.Fprintf(&b, "(deny network-outbound (require-not %s))\n", any("remote tcp", ports))
				fmt.Fprintf(&b, "(deny network-inbound (require-not %s))\n", any("local tcp", ports))
				fmt.Fprintf(&b, "(deny network-bind (require-not %s))\n", any("local tcp", ports))
			}
		}
	}
	for _, h := range append(slices.Clone(pol.Hide), darwinLeases) {
		fmt.Fprintf(&b, "(deny file-read* file-write* (subpath %s))\n", strconv.Quote(h))
	}
	return b.String()
}

// The Seatbelt mark or leased UID keeps the tree after the supervisor exits.
func track() error           { return nil }
func reapOrphans(bool) error { return nil }

// confine is the Linux Landlock path; Seatbelt confines through sandbox-exec.
func confine(string, []string) error { return fmt.Errorf("runtime: no Landlock confiner on macOS") }

func ownCgroup() (string, error) { return "", nil } // no cgroups on macOS
