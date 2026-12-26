package runtime

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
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

// removeDarwinTree deletes name from an opened directory, so a rename cannot
// redirect the helper to a different parent. rm neither follows links nor
// crosses descendant mounts, and goes on past anything macOS refuses. This
// runs only in the dedicated helper process.
func removeDarwinTree(ctx context.Context, dir *os.File, name string) error {
	if err := dir.Chdir(); err != nil {
		return err
	}
	cmd := exec.CommandContext(ctx, "/bin/rm", "-rfx", "--", name)
	cmd.Env = []string{}
	if out, err := cmd.CombinedOutput(); err != nil {
		return fmt.Errorf("%w: %s", err, strings.TrimSpace(string(out)))
	}
	return nil
}
