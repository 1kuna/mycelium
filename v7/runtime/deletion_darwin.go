package runtime

import (
	"context"
	"errors"
	"fmt"
	"io"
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

	deletion := darwinDeletion{clearUserFlags: true}
	if err := deletion.emptyFolder(context.Background(), fd, name, tree); err != nil {
		return fmt.Errorf("empty attempt tree: %w", err)
	}
	if err := unlinkDarwinEntry(fd, name, tree, unix.AT_REMOVEDIR); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return fmt.Errorf("remove attempt root: %w", err)
	}
	if err := unix.Fstatat(fd, name, &tree, unix.AT_SYMLINK_NOFOLLOW); !errors.Is(err, fs.ErrNotExist) {
		return fmt.Errorf("attempt tree still present or unreadable after removal: %v", err)
	}
	return nil
}

type darwinDeletion struct {
	verify         func() error
	clearUserFlags bool
}

// Descend only into the directory that was inspected, on the parent's volume.
// A link is only ever the operand of unlinkat, never a directory to open.
func (d darwinDeletion) emptyFolder(ctx context.Context, parent int, name string, expected unix.Stat_t) error {
	if err := ctx.Err(); err != nil {
		return err
	}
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
	if st.Dev != expected.Dev || st.Ino != expected.Ino {
		return unix.ESTALE
	}
	if d.clearUserFlags {
		clearDarwinUserFlags(fd, st)
	}
	for {
		var first error
		removed := false
		err := visitDarwinNames(ctx, f.Readdirnames, func(child string) error {
			flags := 0
			var entry unix.Stat_t
			err := unix.Fstatat(fd, child, &entry, unix.AT_SYMLINK_NOFOLLOW)
			if err == nil && entry.Dev != expected.Dev {
				err = unix.EXDEV
			}
			if err == nil && entry.Mode&unix.S_IFMT == unix.S_IFDIR {
				err = d.emptyFolder(ctx, fd, child, entry)
				flags = unix.AT_REMOVEDIR
			}
			if err == nil {
				if d.clearUserFlags && flags == 0 && entry.Flags&darwinUserLockFlags != 0 && entry.Nlink == 1 {
					unlockDarwinFile(fd, child, entry)
				}
				// The initial account census can go stale while descending.
				if d.verify != nil {
					if err := d.verify(); err != nil {
						return err
					}
				}
				if err := ctx.Err(); err != nil {
					return err
				}
				err = unlinkDarwinEntry(fd, child, entry, flags)
			}
			if err == nil {
				removed = true
			} else if first == nil && !errors.Is(err, fs.ErrNotExist) {
				first = &fs.PathError{Op: "remove", Path: child, Err: err}
			}
			return nil
		})
		if first != nil || err != nil {
			return errors.Join(first, err)
		}
		// Unlinks can invalidate the read offset. Check from the beginning and
		// make another pass if we made progress and there are entries left.
		if _, err := f.Seek(0, io.SeekStart); err != nil {
			return err
		}
		if _, err := f.Readdirnames(1); err == io.EOF {
			return nil
		} else if err != nil || !removed {
			return errors.Join(unix.ENOTEMPTY, err)
		}
		if _, err := f.Seek(0, io.SeekStart); err != nil {
			return err
		}
	}
}

func unlinkDarwinEntry(parent int, name string, expected unix.Stat_t, flags int) error {
	var st unix.Stat_t
	if err := unix.Fstatat(parent, name, &st, unix.AT_SYMLINK_NOFOLLOW); err != nil {
		return err
	}
	if st.Dev != expected.Dev || st.Ino != expected.Ino {
		return unix.ESTALE
	}
	return unix.Unlinkat(parent, name, flags)
}

const darwinUserLockFlags = unix.UF_IMMUTABLE | unix.UF_APPEND

func unlockDarwinFile(parent int, name string, expected unix.Stat_t) {
	// O_SYMLINK opens a link itself. O_EVTONLY avoids opening special files
	// for data access. Leave files with links outside the attempt untouched.
	fd, err := unix.Openat(parent, name, unix.O_EVTONLY|unix.O_SYMLINK|unix.O_NONBLOCK|unix.O_CLOEXEC, 0)
	if err != nil {
		return
	}
	defer unix.Close(fd)
	var st unix.Stat_t
	if unix.Fstat(fd, &st) == nil && st.Dev == expected.Dev && st.Ino == expected.Ino && st.Nlink == 1 && st.Mode&unix.S_IFMT != unix.S_IFDIR {
		clearDarwinUserFlags(fd, st)
	}
}

func clearDarwinUserFlags(fd int, st unix.Stat_t) {
	if st.Flags&darwinUserLockFlags != 0 && st.Flags&(unix.SF_IMMUTABLE|unix.SF_APPEND) == 0 {
		_ = unix.Fchflags(fd, int(st.Flags&^darwinUserLockFlags))
	}
}
