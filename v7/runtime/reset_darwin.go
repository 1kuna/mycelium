package runtime

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"os/user"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"time"

	"golang.org/x/sys/unix"
)

const darwinUserFolders = "/private/var/folders"

// resetDarwinUserDirs runs as root through the installed helper. The worker
// holds the old UID's lease lock until it has fenced the attempt workspace.
func resetDarwinUserDirs(action context.Context, uid uint32) error {
	if recovered, err := resumeDarwinRotation(action, uid); err != nil || recovered {
		return err
	}
	ctx, cancel := context.WithTimeout(action, 10*time.Second)
	defer cancel()
	if err := checkDarwinJobServices(uid); err != nil {
		return err
	}
	dir, err := darwinAccountDirectory(ctx, uid)
	if err != nil {
		return err
	}
	if err := bootoutDarwinJob(ctx, uid); err != nil {
		return err
	}
	return rotateDarwinJob(action, uid, dir)
}

func stopDarwinJobServices(uid uint32) error {
	if _, err := darwinJobAccount(uid); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	return bootoutDarwinJob(ctx, uid)
}

// A process census can find launchd services after the attempt's own
// supervisor and monitor have exited. Check the kernel executable path.
func checkDarwinJobServices(uid uint32) error {
	pids, pending, err := darwinJobMembers(uid)
	if err != nil {
		return err
	}
	if pending {
		return errors.New("plain macOS job account still has processes")
	}
	for _, pid := range pids {
		if !darwinHelper(darwinProcessPath(pid)) {
			return errors.New("plain macOS job account still has processes")
		}
	}
	return nil
}

// darwinHelper reports a program macOS itself starts for an account. Which ones
// depends on the job: app containers, signatures and simulators each bring some.
func darwinHelper(path string) bool {
	switch path {
	case "/usr/sbin/distnoted",
		"/System/Library/Frameworks/Metal.framework/Versions/A/XPCServices/MTLCompilerService.xpc/Contents/MacOS/MTLCompilerService",
		"/Library/Developer/PrivateFrameworks/CoreSimulator.framework/Versions/A/XPCServices/com.apple.CoreSimulator.CoreSimulatorService.xpc/Contents/MacOS/com.apple.CoreSimulator.CoreSimulatorService":
		return true
	}
	return filepath.Dir(path) == "/usr/libexec"
}

func bootoutDarwinJob(ctx context.Context, uid uint32) error {
	if err := checkDarwinJobServices(uid); err != nil {
		return err
	}
	bootout := exec.CommandContext(ctx, "/bin/launchctl", "bootout", "user/"+strconv.FormatUint(uint64(uid), 10))
	bootout.Env = []string{"LC_ALL=C"}
	if out, err := bootout.CombinedOutput(); err != nil && strings.TrimSpace(string(out)) != "Boot-out failed: 3: No such process" {
		return fmt.Errorf("reset plain macOS account bootstrap domain: %w: %s", err, strings.TrimSpace(string(out)))
	}
	tick := time.NewTicker(25 * time.Millisecond)
	defer tick.Stop()
	for {
		pids, pending, err := darwinJobMembers(uid)
		if err != nil || len(pids) == 0 && !pending {
			return err
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("plain macOS job account still has processes after bootstrap teardown: %w", ctx.Err())
		case <-tick.C:
		}
	}
}

func darwinAccountDirectory(ctx context.Context, uid uint32) (string, error) {
	u, err := darwinJobAccount(uid)
	if err != nil {
		return "", err
	}
	locations := []struct{ setting, leaf string }{{"DARWIN_USER_DIR", "0"}, {"DARWIN_USER_TEMP_DIR", "T"}, {"DARWIN_USER_CACHE_DIR", "C"}}
	var parent string
	for _, loc := range locations {
		raw, err := darwinSudoContext(ctx, "#"+u.Uid, "/usr/bin/getconf", loc.setting).Output()
		if err != nil {
			return "", err
		}
		dir := canonical(strings.TrimSpace(string(raw)))
		if filepath.Base(dir) != loc.leaf || (parent != "" && filepath.Dir(dir) != parent) {
			return "", errors.New("Darwin per-user directories do not share the expected parent")
		}
		if err := checkDarwinAccountDir(dir, uid); err != nil {
			return "", err
		}
		parent = filepath.Dir(dir)
	}
	return parent, nil
}

func checkDarwinAccountDir(dir string, uid uint32) error {
	rel, err := filepath.Rel(darwinUserFolders, dir)
	depth := strings.Count(rel, "/")
	if err != nil || !filepath.IsLocal(rel) || (depth != 1 && depth != 2) || canonical(dir) != dir {
		return errors.New("unexpected Darwin per-user directory")
	}
	info, err := os.Lstat(dir)
	if err != nil {
		return err
	}
	st := info.Sys().(*syscall.Stat_t)
	if !info.IsDir() || st.Uid != uid || st.Flags&unix.SF_NOUNLINK == 0 {
		return errors.New("unexpected ownership or system flags on Darwin per-user directory")
	}
	return nil
}

// The UID owns the whole container, including siblings of 0, T, and C.
// Anchor the audit and accounting at that container.
func auditDarwinRoot(root *os.Root, dir string, uid uint32, probe func(darwinResidueProbe) error) ([]darwinResidue, error) {
	info, err := root.Lstat(".")
	if err != nil {
		return nil, err
	}
	st := info.Sys().(*syscall.Stat_t)
	if !info.IsDir() || st.Uid != uid || info.Mode().Perm()&0022 != 0 || !darwinACLCannotGrant(dir, info) {
		return nil, errors.New("cannot establish custody of the retired macOS per-user container")
	}
	names, err := darwinNames(root, ".")
	if err != nil {
		return nil, err
	}
	if err := auditDarwinPublicResidue(root, uid, dir, st, names, true, probe); err != nil {
		return nil, err
	}
	var residue []darwinResidue
	for _, name := range names {
		left := darwinResidue{Parent: dir, Name: name, Device: st.Dev, Inode: st.Ino}
		left.Bytes, left.Unmeasured = darwinResidueBytes(root, left.Name)
		residue = append(residue, left)
	}
	return residue, nil
}

type darwinResidueTree interface {
	Open(string) (*os.File, error)
	Lstat(string) (os.FileInfo, error)
	OpenRoot(string) (*os.Root, error)
}

func auditDarwinPublicResidue(root darwinResidueTree, uid uint32, dir string, st *syscall.Stat_t, names []string, container bool, probe func(darwinResidueProbe) error) error {
	request := darwinResidueProbe{Parent: dir, Device: st.Dev, Inode: st.Ino}
	for _, name := range names {
		info, err := root.Lstat(name)
		privateCache := container && (name == "T" || name == "C")
		if !privateCache && errors.Is(err, syscall.EPERM) {
			request.Names = append(request.Names, name)
			continue
		}
		if err != nil {
			return err
		}
		path := filepath.Join(dir, name)
		owner := info.Sys().(*syscall.Stat_t).Uid
		mode := info.Mode().Perm()
		if privateCache && (!info.IsDir() || owner != uid || mode&0077 != 0) {
			return errors.New("retired macOS temp or cache directory is accessible to another UID")
		}
		if (owner != uid && owner != 0) || (!info.IsDir() && !info.Mode().IsRegular()) ||
			mode&0022 != 0 || !darwinACLCannotGrant(path, info) {
			return errors.New("retired macOS per-user data may be accessible to another UID")
		}
		if mode&0077 == 0 {
			continue
		}
		if !info.IsDir() {
			return errors.New("retired macOS per-user data may be accessible to another UID")
		}
		if err := auditDarwinSearchableChild(root, name, path, uid, info, probe); err != nil {
			return err
		}
	}
	if len(request.Names) != 0 {
		return probe(request)
	}
	return nil
}

func auditDarwinSearchableChild(parent darwinResidueTree, name, path string, uid uint32, expected os.FileInfo, probe func(darwinResidueProbe) error) error {
	root, err := parent.OpenRoot(name)
	if err != nil {
		return err
	}
	defer root.Close()
	info, err := root.Lstat(".")
	if err != nil {
		return err
	}
	if !os.SameFile(info, expected) || info.Mode() != expected.Mode() || !darwinACLCannotGrant(path, info) {
		return errors.New("retired macOS per-user subtree changed during audit")
	}
	names, err := darwinNames(root, ".")
	if err != nil {
		return err
	}
	return auditDarwinPublicResidue(root, uid, path, info.Sys().(*syscall.Stat_t), names, false, probe)
}

// darwinNames lists dir without looking at its entries. Listing them any other
// way under an os.Root fails as a whole when macOS protects one of them, as it
// does LaunchServices' vault in a job account's folder, even from root.
func darwinNames(root interface {
	Open(string) (*os.File, error)
}, dir string) ([]string, error) {
	f, err := root.Open(dir)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	names, err := f.Readdirnames(-1)
	slices.Sort(names)
	return names, err
}

type darwinResidueProbe struct {
	Parent string
	Device int32
	Inode  uint64
	Names  []string
}

func probeDarwinResidue(action context.Context, peer uint32, request darwinResidueProbe) error {
	group, err := user.LookupGroup(darwinJobGroup)
	if err != nil {
		return err
	}
	gid, err := strconv.ParseUint(group.Gid, 10, 32)
	if err != nil || gid == 0 {
		return errors.New("invalid macOS job group for retirement audit")
	}
	data, err := json.Marshal(request)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(action, 10*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, darwinJobHelper, childArg, "darwin-job-processes", "audit-peer", strconv.FormatUint(uint64(peer), 10))
	cmd.Dir, cmd.Env, cmd.Stdin = "/", []string{}, bytes.NewReader(data)
	cmd.WaitDelay = time.Second
	// Use the replacement's fresh real and effective UID with the job group,
	// before it has an account or can be leased. Inherit no privileged groups.
	cmd.SysProcAttr = &syscall.SysProcAttr{Credential: &syscall.Credential{Uid: peer, Gid: uint32(gid)}}
	if out, err := cmd.CombinedOutput(); err != nil {
		return fmt.Errorf("verify macOS per-user data from a fresh job UID: %w: %s", err, strings.TrimSpace(string(out)))
	}
	return nil
}

func auditDarwinResidueAsPeer() error {
	var request darwinResidueProbe
	if err := json.NewDecoder(os.Stdin).Decode(&request); err != nil {
		return err
	}
	root, err := os.OpenRoot(request.Parent)
	if err != nil {
		return err
	}
	defer root.Close()
	info, err := root.Lstat(".")
	if err != nil {
		return err
	}
	st := info.Sys().(*syscall.Stat_t)
	if !info.IsDir() || st.Ino != request.Inode || st.Dev != request.Device || st.Uid == uint32(os.Getuid()) {
		return errors.New("retired macOS per-user directory changed during peer audit")
	}
	return verifyDarwinOpaqueResidue(root, request.Names)
}

func verifyDarwinOpaqueResidue(root interface {
	Lstat(string) (os.FileInfo, error)
	Open(string) (*os.File, error)
}, names []string) error {
	for _, name := range names {
		if !filepath.IsLocal(name) || filepath.Base(name) != name || name == "." {
			return errors.New("invalid macOS retirement audit entry")
		}
		if _, err := root.Lstat(name); !errors.Is(err, syscall.EPERM) {
			return errors.New("cannot prove macOS kernel protection of retired per-user metadata")
		}
		file, err := root.Open(name)
		if err == nil {
			_ = file.Close()
		}
		if !errors.Is(err, syscall.EPERM) {
			return errors.New("cannot prove macOS kernel protection of retired per-user contents")
		}
	}
	return nil
}

func darwinResidueBytes(root *os.Root, name string) (bytes uint64, unmeasured int) {
	return countDarwinResidue(context.Background(), root, name)
}

func countDarwinResidue(ctx context.Context, root *os.Root, name string) (bytes uint64, unmeasured int) {
	info, err := root.Lstat(name)
	if err != nil {
		return 0, 1
	}
	bytes = uint64(info.Sys().(*syscall.Stat_t).Blocks) * 512
	if !info.IsDir() {
		return bytes, 0
	}
	f, err := root.Open(name)
	if err != nil {
		return bytes, 1
	}
	defer f.Close()
	err = visitDarwinNames(ctx, f.Readdirnames, func(child string) error {
		more, missed := countDarwinResidue(ctx, root, filepath.Join(name, child))
		bytes, unmeasured = bytes+more, unmeasured+missed
		return nil
	})
	if err != nil {
		unmeasured++
	}
	return bytes, unmeasured
}

// Bound work between deadline checks even for a single very large folder.
func visitDarwinNames(ctx context.Context, read func(int) ([]string, error), visit func(string) error) error {
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		names, err := read(64)
		for _, name := range names {
			if err := ctx.Err(); err != nil {
				return err
			}
			if err := visit(name); err != nil {
				return err
			}
		}
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err
		}
	}
}

// Only empty the two private, system-pinned folders. Never unlink either
// folder, change file flags or use a child path from the ledger.
func clearDarwinCache(ctx context.Context, root *os.Root, uid uint32, dir darwinResidue) (darwinResidue, bool) {
	info, err := root.Lstat(dir.Name)
	if errors.Is(err, os.ErrNotExist) {
		return dir, false
	}
	if err != nil || !info.IsDir() || info.Mode().Perm()&0077 != 0 {
		return dir, true
	}
	st := info.Sys().(*syscall.Stat_t)
	if st.Uid != uid || st.Dev != dir.Device || st.Flags&unix.SF_NOUNLINK == 0 {
		return dir, true
	}
	return emptyDarwinCache(ctx, root, dir, st.Ino, func() error { return verifyDarwinRetiredUID(uid) })
}

func emptyDarwinCache(ctx context.Context, root *os.Root, dir darwinResidue, inode uint64, verify func() error) (darwinResidue, bool) {
	parent, err := root.Open(".")
	if err != nil {
		return dir, true
	}
	defer parent.Close()
	if emptyDarwinFolder(ctx, int(parent.Fd()), dir.Name, dir.Device, inode, verify) == nil {
		return dir, false
	}
	if ctx.Err() == nil {
		dir.Bytes, dir.Unmeasured = countDarwinResidue(ctx, root, dir.Name)
	}
	return dir, true
}

// Compare the opened directory with the one inspected by the caller at
// every level. A link is only ever the operand of unlinkat.
func emptyDarwinFolder(ctx context.Context, parent int, name string, device int32, inode uint64, verify func() error) error {
	fd, err := unix.Openat(parent, name, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return err
	}
	f := os.NewFile(uintptr(fd), name)
	defer f.Close()
	var st unix.Stat_t
	if err := unix.Fstat(fd, &st); err != nil {
		return err
	}
	if st.Dev != device || st.Ino != inode {
		return unix.ESTALE
	}
	var first error
	err = visitDarwinNames(ctx, f.Readdirnames, func(child string) error {
		flags := 0
		err := unix.Fstatat(fd, child, &st, unix.AT_SYMLINK_NOFOLLOW)
		if err == nil && st.Dev != device {
			err = unix.EXDEV
		}
		if err == nil && st.Mode&unix.S_IFMT == unix.S_IFDIR {
			err = emptyDarwinFolder(ctx, fd, child, device, st.Ino, verify)
			flags = unix.AT_REMOVEDIR
		}
		if err == nil {
			// Measuring a sibling or descending a subtree can make the
			// initial account census stale. Check again at each unlink.
			if err := verify(); err != nil {
				return err
			}
			if err := ctx.Err(); err != nil {
				return err
			}
			err = unix.Unlinkat(fd, child, flags)
		}
		if first == nil && err != nil && !errors.Is(err, os.ErrNotExist) {
			first = err
		}
		return nil
	})
	if first != nil || err != nil {
		return errors.Join(first, err)
	}
	// Removing entries can invalidate the directory offset. Only a fresh
	// read from the beginning can establish that nothing remains.
	if _, err := f.Seek(0, io.SeekStart); err != nil {
		return err
	}
	if _, err := f.Readdirnames(1); err != io.EOF {
		return errors.Join(unix.ENOTEMPTY, err)
	}
	return nil
}
