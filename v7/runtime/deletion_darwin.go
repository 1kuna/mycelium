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

	"mycelium/v7/localfs"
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
	if tree.Dev != gate.Dev {
		return &localfs.MountBoundaryError{Path: path}
	}
	if tree.Mode&unix.S_IFMT != unix.S_IFDIR || tree.Uid != uid {
		return errors.New("attempt root is not a worker-owned directory on the attempts volume")
	}

	deletion := darwinDeletion{clearUserFlags: true, path: path}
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
	path           string
	verify         func() error
	clearUserFlags bool
	keepPinned     bool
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
	if st.Dev != expected.Dev {
		return &localfs.MountBoundaryError{Path: d.path}
	}
	if st.Ino != expected.Ino {
		return unix.ESTALE
	}
	if d.clearUserFlags {
		_ = clearDarwinUserFlags(fd, st)
	}
	for {
		var first error
		var pinned map[string]uint64
		removed := false
		err := visitDarwinNames(ctx, f.Readdirnames, func(child string) error {
			path := filepath.Join(d.path, child)
			flags := 0
			var entry unix.Stat_t
			err := unix.Fstatat(fd, child, &entry, unix.AT_SYMLINK_NOFOLLOW)
			if err == nil && entry.Dev != expected.Dev {
				err = &localfs.MountBoundaryError{Path: path}
			}
			if err == nil && entry.Mode&unix.S_IFMT == unix.S_IFDIR {
				next := d
				next.path = path
				err = next.emptyFolder(ctx, fd, child, entry)
				flags = unix.AT_REMOVEDIR
			}
			if err == nil {
				// The initial account census can go stale while descending.
				if d.verify != nil {
					if err := d.verify(); err != nil {
						return err
					}
				}
				if err := ctx.Err(); err != nil {
					return err
				}
				switch {
				case d.keepPinned && flags == unix.AT_REMOVEDIR && entry.Flags&unix.SF_NOUNLINK != 0:
					// The recursive pass already checked this directory's contents.
					if pinned == nil {
						pinned = make(map[string]uint64)
					}
					pinned[child] = entry.Ino
					return nil
				case d.clearUserFlags && flags == 0 && entry.Flags&darwinUserLockFlags != 0:
					err = unlinkLockedDarwinFile(fd, child, entry)
				default:
					err = unlinkDarwinEntry(fd, child, entry, flags)
				}
			}
			if err == nil {
				removed = true
			} else if first == nil && !errors.Is(err, fs.ErrNotExist) {
				first = err
				var mount *localfs.MountBoundaryError
				if !errors.As(err, &mount) {
					first = &fs.PathError{Op: "remove", Path: path, Err: err}
				}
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
		err = visitDarwinNames(ctx, f.Readdirnames, func(child string) error {
			inode, ok := pinned[child]
			if !ok {
				return unix.ENOTEMPTY
			}
			var entry unix.Stat_t
			if err := unix.Fstatat(fd, child, &entry, unix.AT_SYMLINK_NOFOLLOW); err != nil {
				return err
			}
			if entry.Dev != expected.Dev || entry.Ino != inode || entry.Flags&unix.SF_NOUNLINK == 0 {
				return unix.ESTALE
			}
			return nil
		})
		if !errors.Is(err, unix.ENOTEMPTY) || !removed {
			return err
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

func unlinkLockedDarwinFile(parent int, name string, expected unix.Stat_t) (err error) {
	// O_SYMLINK opens a link itself. O_EVTONLY avoids opening special files
	// for data access.
	fd, err := unix.Openat(parent, name, unix.O_EVTONLY|unix.O_SYMLINK|unix.O_NONBLOCK|unix.O_CLOEXEC, 0)
	if err != nil {
		return err
	}
	defer unix.Close(fd)
	var st unix.Stat_t
	if err := unix.Fstat(fd, &st); err != nil {
		return err
	}
	if st.Dev != expected.Dev || st.Ino != expected.Ino || st.Mode&unix.S_IFMT == unix.S_IFDIR {
		return unix.ESTALE
	}
	locks := st.Flags & darwinUserLockFlags
	if locks == 0 || st.Flags&(unix.SF_IMMUTABLE|unix.SF_APPEND) != 0 {
		return unlinkDarwinEntry(parent, name, st, 0)
	}
	if err := clearDarwinUserFlags(fd, st); err != nil {
		return err
	}
	defer func() {
		// Restore the flags on the same inode if another name survives or
		// unlink failed. Never reopen a path to restore them.
		current := st
		if statErr := unix.Fstat(fd, &current); statErr != nil {
			err = errors.Join(err, statErr, unix.Fchflags(fd, int(st.Flags)))
		} else if current.Nlink != 0 {
			if restoreErr := unix.Fchflags(fd, int(current.Flags|locks)); restoreErr != nil {
				err = errors.Join(err, fmt.Errorf("restore file flags: %w", restoreErr))
			}
		}
	}()
	return unlinkDarwinEntry(parent, name, st, 0)
}

func clearDarwinUserFlags(fd int, st unix.Stat_t) error {
	if st.Flags&darwinUserLockFlags != 0 && st.Flags&(unix.SF_IMMUTABLE|unix.SF_APPEND) == 0 {
		return unix.Fchflags(fd, int(st.Flags&^darwinUserLockFlags))
	}
	return nil
}
