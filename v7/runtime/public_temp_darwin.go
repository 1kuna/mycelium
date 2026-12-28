package runtime

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"os/user"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"

	"golang.org/x/sys/unix"
)

var darwinPublicTemp = [...]string{"/private/tmp", "/private/var/tmp"}

type darwinTempEntry struct {
	Root  int
	Name  string
	Inode uint64
}

// Scan the shared directories once for the accounts retired since the last
// maintenance pass. A ledger written by an older worker starts with all
// retired accounts eligible. The active roster and pending replacement are
// never eligible, even if they also appear in the ledger.
func (ledger *darwinRotationLedger) cleanPublicTemp(ctx context.Context, roster []uint32) bool {
	candidates := make(map[uint32][]darwinTempEntry)
	for _, account := range ledger.Retired {
		uid := account.UID
		if account.PublicTempScanned || uid < 1<<30 || uid >= 1<<31 || slices.Contains(roster, uid) ||
			ledger.Pending != nil && (ledger.Pending.UID == uid || ledger.Pending.Replacement == uid) {
			continue
		}
		candidates[uid] = nil
	}
	if len(candidates) == 0 {
		return false
	}
	var roots []*os.File
	for i, path := range darwinPublicTemp {
		fd, err := unix.Open(path, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
		if err != nil {
			return false
		}
		root := os.NewFile(uintptr(fd), path)
		defer root.Close()
		roots = append(roots, root)
		if err := collectDarwinTempEntries(ctx, i, root, candidates); err != nil {
			return false
		}
	}
	changed := false
	for i := range ledger.Retired {
		if ctx.Err() != nil {
			break
		}
		account := &ledger.Retired[i]
		entries, ok := candidates[account.UID]
		if !ok {
			continue
		}
		if len(entries) != 0 && (verifyDarwinRetiredUID(account.UID) != nil ||
			runDarwinTempCleanup(ctx, account.UID, roots, entries) != nil) {
			continue
		}
		account.PublicTempScanned = true
		changed = true
	}
	return changed
}

func darwinStickyTemp(fd int) (unix.Stat_t, error) {
	var st unix.Stat_t
	err := unix.Fstat(fd, &st)
	if err == nil && (st.Uid != 0 || st.Mode&unix.S_IFMT != unix.S_IFDIR || st.Mode&unix.S_ISVTX == 0) {
		err = unix.EPERM
	}
	return st, err
}

func collectDarwinTempEntries(ctx context.Context, index int, root *os.File, candidates map[uint32][]darwinTempEntry) error {
	fd := int(root.Fd())
	st, err := darwinStickyTemp(fd)
	if err != nil {
		return err
	}
	return visitDarwinNames(ctx, root.Readdirnames, func(name string) error {
		var entry unix.Stat_t
		if err := unix.Fstatat(fd, name, &entry, unix.AT_SYMLINK_NOFOLLOW); err != nil {
			if errors.Is(err, fs.ErrNotExist) {
				return nil
			}
			return err
		}
		if _, eligible := candidates[entry.Uid]; eligible && entry.Dev == st.Dev {
			candidates[entry.Uid] = append(candidates[entry.Uid], darwinTempEntry{index, name, entry.Ino})
		}
		return nil
	})
}

func runDarwinTempCleanup(ctx context.Context, uid uint32, roots []*os.File, entries []darwinTempEntry) error {
	group, err := user.LookupGroup(darwinJobGroup)
	if err != nil {
		return err
	}
	gid, err := strconv.ParseUint(group.Gid, 10, 32)
	if err != nil || gid == 0 {
		return errors.New("invalid macOS job group for public temporary cleanup")
	}
	data, err := json.Marshal(entries)
	if err != nil {
		return err
	}
	cmd := exec.CommandContext(ctx, darwinJobHelper, childArg, "darwin-job-processes", "clean-public-temp", strconv.FormatUint(uint64(uid), 10))
	cmd.Dir, cmd.Env, cmd.Stdin = "/", []string{}, bytes.NewReader(data)
	cmd.ExtraFiles = roots
	// Let the kernel enforce sticky directory ownership at unlink time, even
	// if a name was removed and reused after our identity check.
	cmd.SysProcAttr = &syscall.SysProcAttr{Credential: &syscall.Credential{Uid: uid, Gid: uint32(gid)}}
	if output, err := cmd.CombinedOutput(); err != nil {
		return fmt.Errorf("clean retired macOS public temporary files: %w: %s", err, strings.TrimSpace(string(output)))
	}
	return nil
}

func cleanDarwinPublicTempAsOwner(uid uint32) error {
	var entries []darwinTempEntry
	if err := json.NewDecoder(os.Stdin).Decode(&entries); err != nil {
		return err
	}
	for _, entry := range entries {
		if entry.Root < 0 || entry.Root >= len(darwinPublicTemp) {
			return unix.EINVAL
		}
		fd := 3 + entry.Root // inherited opened directory from maintenance
		if err := removeDarwinTempEntry(context.Background(), fd, uid, entry); err != nil &&
			!errors.Is(err, fs.ErrNotExist) && !errors.Is(err, unix.ESTALE) && !errors.Is(err, unix.EXDEV) &&
			!errors.Is(err, fs.ErrPermission) && !errors.Is(err, unix.ENOTEMPTY) {
			return err
		}
	}
	return nil
}

func removeDarwinTempEntry(ctx context.Context, fd int, uid uint32, entry darwinTempEntry) error {
	if !filepath.IsLocal(entry.Name) || filepath.Base(entry.Name) != entry.Name || entry.Name == "." {
		return unix.EINVAL
	}
	parent, err := darwinStickyTemp(fd)
	if err != nil {
		return err
	}
	var st unix.Stat_t
	if err := unix.Fstatat(fd, entry.Name, &st, unix.AT_SYMLINK_NOFOLLOW); err != nil {
		return err
	}
	if st.Uid != uid || st.Ino != entry.Inode || st.Dev != parent.Dev {
		return unix.ESTALE
	}
	flags := 0
	if st.Mode&unix.S_IFMT == unix.S_IFDIR {
		deletion := darwinDeletion{owner: uid}
		if err := deletion.emptyFolder(ctx, fd, entry.Name, st); err != nil {
			return err
		}
		flags = unix.AT_REMOVEDIR
	}
	return unlinkDarwinEntry(fd, entry.Name, st, flags)
}
