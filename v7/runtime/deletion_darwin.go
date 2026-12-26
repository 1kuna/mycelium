package runtime

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"syscall"

	"golang.org/x/sys/unix"
)

func (r *Runner) RemoveReleasedAttempt(ctx context.Context, root string) error {
	if !r.cfg.Installed || !darwinPlainJobs() ||
		filepath.Dir(root) != filepath.Join(r.cfg.StateRoot, "attempts") {
		return errors.New("plain macOS job helper is unavailable for this attempt")
	}
	path := filepath.Join(canonical(filepath.Dir(root)), filepath.Base(root))
	cmd := darwinSudoContext(ctx, "", darwinJobHelper, childArg, "darwin-remove-attempt", path)
	if out, err := cmd.CombinedOutput(); err != nil {
		return fmt.Errorf("remove released macOS attempt: %w: %s", err, strings.TrimSpace(string(out)))
	}
	return nil
}

func darwinRemoveAttempt(path string) error {
	// sudo supplies the invoking worker's real UID. Slot UIDs may never
	// authorize privileged deletion, even on a host with broader sudo rules.
	uid, err := strconv.ParseUint(os.Getenv("SUDO_UID"), 10, 32)
	if os.Geteuid() != 0 || err != nil || uid == 0 || uid >= 1<<30 {
		return syscall.EPERM
	}
	return removeDarwinAttempt(path, uint32(uid))
}

var darwinAttemptName = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_.-]{0,127}-[0-9]+$`)

func removeDarwinAttempt(path string, uid uint32) error {
	parent, name := filepath.Dir(path), filepath.Base(path)
	if !filepath.IsAbs(path) || filepath.Clean(path) != path || filepath.Base(parent) != "attempts" ||
		!darwinAttemptName.MatchString(name) || strings.Contains(name, "..") {
		return errors.New("expected one named attempt in the worker's attempts directory")
	}
	fd, err := unix.Open(parent, unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return err
	}
	dir := os.NewFile(uintptr(fd), parent)
	defer dir.Close()
	var gate, tree unix.Stat_t
	if err := unix.Fstat(fd, &gate); err != nil {
		return err
	}
	if gate.Uid != uid || gate.Mode&022 != 0 {
		return errors.New("attempts directory is not private to the worker")
	}
	err = unix.Fstatat(fd, name, &tree, unix.AT_SYMLINK_NOFOLLOW)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if tree.Mode&unix.S_IFMT != unix.S_IFDIR || tree.Uid != uid || tree.Dev != gate.Dev {
		return errors.New("attempt root is not a worker-owned directory on the attempts volume")
	}

	if err := removeDarwinTree(context.Background(), dir, name); err != nil {
		return fmt.Errorf("remove attempt tree: %w", err)
	}
	if err := unix.Fstatat(fd, name, &tree, unix.AT_SYMLINK_NOFOLLOW); !errors.Is(err, fs.ErrNotExist) {
		return fmt.Errorf("attempt tree still present or unreadable after removal: %v", err)
	}
	return nil
}

// removeDarwinTree deletes name from an opened directory as root. A process of
// another job can still act as the old account, through a set-user-ID program
// it left, and change the tree meanwhile. So every step starts from an open
// folder and never follows a link or enters another volume. It goes on past
// anything it cannot delete and returns the first such error.
func removeDarwinTree(ctx context.Context, dir *os.File, name string) error {
	var st unix.Stat_t
	if err := unix.Fstat(int(dir.Fd()), &st); err != nil {
		return err
	}
	return removeDarwinEntry(ctx, int(dir.Fd()), name, st.Dev)
}

func removeDarwinEntry(ctx context.Context, parent int, name string, device int32) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	var st unix.Stat_t
	if err := unix.Fstatat(parent, name, &st, unix.AT_SYMLINK_NOFOLLOW); err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return nil
		}
		return &fs.PathError{Op: "stat", Path: name, Err: err}
	}
	if st.Dev != device {
		return &fs.PathError{Op: "remove", Path: name, Err: unix.EXDEV}
	}
	var first error
	flag := 0
	if st.Mode&unix.S_IFMT == unix.S_IFDIR {
		first = removeDarwinEntries(ctx, parent, name, device)
		flag = unix.AT_REMOVEDIR
	} else if st.Flags&(unix.UF_IMMUTABLE|unix.UF_APPEND) != 0 {
		unlockDarwinFile(parent, name, device)
	}
	err := unix.Unlinkat(parent, name, flag)
	if err == nil || errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if first == nil {
		first = &fs.PathError{Op: "remove", Path: name, Err: err}
	}
	return first
}

func removeDarwinEntries(ctx context.Context, parent int, name string, device int32) error {
	fd, err := unix.Openat(parent, name, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return &fs.PathError{Op: "open", Path: name, Err: err}
	}
	dir := os.NewFile(uintptr(fd), name)
	defer dir.Close()
	// Check what was opened: the name may have changed since it was looked at.
	var st unix.Stat_t
	if err := unix.Fstat(fd, &st); err != nil {
		return err
	}
	if st.Dev != device {
		return &fs.PathError{Op: "remove", Path: name, Err: unix.EXDEV}
	}
	clearDarwinLock(fd, st)
	names, first := dir.Readdirnames(-1)
	for _, child := range names {
		if err := removeDarwinEntry(ctx, fd, child, device); err != nil && first == nil {
			first = err
		}
	}
	return first
}

// unlockDarwinFile clears the flags that keep a file from being deleted. A
// file with another name may belong to something outside the tree.
func unlockDarwinFile(parent int, name string, device int32) {
	fd, err := unix.Openat(parent, name, unix.O_EVTONLY|unix.O_SYMLINK|unix.O_NONBLOCK|unix.O_CLOEXEC, 0)
	if err != nil {
		return
	}
	defer unix.Close(fd)
	var st unix.Stat_t
	if unix.Fstat(fd, &st) == nil && st.Dev == device && st.Nlink == 1 && st.Mode&unix.S_IFMT != unix.S_IFDIR {
		clearDarwinLock(fd, st)
	}
}

func clearDarwinLock(fd int, st unix.Stat_t) {
	const locked = unix.UF_IMMUTABLE | unix.UF_APPEND
	if st.Flags&locked != 0 {
		_ = unix.Fchflags(fd, int(st.Flags&^locked))
	}
}
