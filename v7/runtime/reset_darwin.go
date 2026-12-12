package runtime

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"

	"golang.org/x/sys/unix"
)

const darwinUserFolders = "/private/var/folders"

// resetDarwinUserDirs runs as root through the installed helper. The worker
// holds the old UID's lease lock until it has fenced the attempt workspace.
func resetDarwinUserDirs(uid uint32) error {
	if recovered, err := resumeDarwinRotation(uid); err != nil || recovered {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := checkDarwinJobServices(uid); err != nil {
		return err
	}
	dirs, err := darwinAccountDirs(ctx, uid)
	if err != nil {
		return err
	}
	if err := bootoutDarwinJob(ctx, uid); err != nil {
		return err
	}
	return resetDarwinJobDirectories(uid, dirs, resetDarwinAccountDir, sealDarwinRetiredDirectory, rotateDarwinJob)
}

func resetDarwinJobDirectories(uid uint32, dirs []string, clear func(string, uint32) ([]darwinResidue, error),
	seal func(string, uint32) (*syscall.Stat_t, error), rotate func(uint32, []darwinResidue) error,
) error {
	var residue []darwinResidue
	for _, dir := range dirs {
		if err := darwinJobIdle(uid); err != nil {
			return err
		}
		left, err := clear(dir, uid)
		if err != nil {
			return err
		}
		if len(left) != 0 {
			sealed, err := seal(dir, uid)
			if err != nil {
				return err
			}
			for i := range left {
				left[i].Device, left[i].Inode = sealed.Dev, sealed.Ino
			}
		}
		residue = append(residue, left...)
	}
	if len(residue) == 0 {
		return nil
	}
	return rotate(uid, residue)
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
		switch darwinProcessPath(pid) {
		case "/usr/sbin/distnoted", "/usr/libexec/lsd", "/usr/libexec/secd",
			"/System/Library/Frameworks/Metal.framework/Versions/A/XPCServices/MTLCompilerService.xpc/Contents/MacOS/MTLCompilerService":
		default:
			return errors.New("plain macOS job account still has processes")
		}
	}
	return nil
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

func sealDarwinRetiredDirectory(dir string, uid uint32) (*syscall.Stat_t, error) {
	if err := checkDarwinAccountDir(dir, uid); err != nil {
		return nil, err
	}
	info, err := os.Lstat(dir)
	if err != nil {
		return nil, err
	}
	if info.Mode().Perm() != 0700 {
		if err := os.Chmod(dir, 0700); err != nil {
			return nil, err
		}
	}
	if err := darwinChmodACL(dir, false, "-N"); err != nil {
		return nil, err
	}
	sealed, err := os.Lstat(dir)
	if err != nil {
		return nil, err
	}
	if !os.SameFile(info, sealed) || !sealed.IsDir() || sealed.Mode().Perm() != 0700 || sealed.Sys().(*syscall.Stat_t).Uid != uid {
		return nil, errors.New("macOS protected directory changed while fencing the retired UID")
	}
	return sealed.Sys().(*syscall.Stat_t), nil
}

func darwinAccountDirs(ctx context.Context, uid uint32) ([]string, error) {
	u, err := darwinJobAccount(uid)
	if err != nil {
		return nil, err
	}
	locations := []struct{ setting, leaf string }{{"DARWIN_USER_DIR", "0"}, {"DARWIN_USER_TEMP_DIR", "T"}, {"DARWIN_USER_CACHE_DIR", "C"}}
	var dirs []string
	for _, loc := range locations {
		raw, err := darwinSudoContext(ctx, "#"+u.Uid, "/usr/bin/getconf", loc.setting).Output()
		if err != nil {
			return nil, err
		}
		dir := canonical(strings.TrimSpace(string(raw)))
		if filepath.Base(dir) != loc.leaf {
			return nil, errors.New("unexpected Darwin per-user directory")
		}
		if err := checkDarwinAccountDir(dir, uid); err != nil {
			return nil, err
		}
		dirs = append(dirs, dir)
	}
	return dirs, nil
}

func checkDarwinAccountDir(dir string, uid uint32) error {
	rel, err := filepath.Rel(darwinUserFolders, dir)
	if err != nil || !filepath.IsLocal(rel) || strings.Count(rel, "/") != 2 || canonical(dir) != dir {
		return errors.New("unexpected Darwin per-user directory")
	}
	info, err := os.Lstat(dir)
	if err != nil {
		return err
	}
	if !info.IsDir() || info.Sys().(*syscall.Stat_t).Uid != uid {
		return errors.New("unexpected ownership of Darwin per-user directory")
	}
	return nil
}

func darwinProtectedResidue(dir, name string) bool {
	switch filepath.Base(dir) + "/" + name {
	case "0/com.apple.LaunchServices.dv", "T/com.apple.MTLCompilerService", "C/com.apple.MTLCompilerService":
		return true
	}
	return false
}

func resetDarwinAccountDir(dir string, uid uint32) ([]darwinResidue, error) {
	root, err := os.OpenRoot(dir)
	if err != nil {
		return nil, err
	}
	defer root.Close()
	return resetDarwinAccountTree(dir, uid, root)
}

type darwinResetTree interface {
	FS() fs.FS
	RemoveAll(string) error
	Lstat(string) (os.FileInfo, error)
}

func resetDarwinAccountTree(dir string, uid uint32, root darwinResetTree) ([]darwinResidue, error) {
	entries, err := fs.ReadDir(root.FS(), ".")
	if err != nil {
		return nil, err
	}
	var residue []darwinResidue
	for _, entry := range entries {
		name := entry.Name()
		if err := root.RemoveAll(name); err != nil {
			if !darwinProtectedResidue(dir, name) || !errors.Is(err, syscall.EPERM) {
				return nil, err
			}
			// LaunchServices can expose its database through entitled OS
			// tools even though the vault itself refuses ordinary reads.
			// Its UID must never be assigned to a later attempt.
			info, statErr := root.Lstat(name)
			if statErr == nil {
				st := info.Sys().(*syscall.Stat_t)
				if !info.IsDir() || st.Uid != uid || st.Flags&unix.SF_NOUNLINK == 0 {
					return nil, err
				}
			} else if !errors.Is(statErr, syscall.EPERM) {
				return nil, statErr
			}
			left := darwinResidue{Parent: dir, Name: name}
			left.Bytes, left.Unmeasured = darwinResidueBytes(root.FS(), name)
			residue = append(residue, left)
		}
	}
	return residue, nil
}

func darwinResidueBytes(root fs.FS, name string) (bytes uint64, unmeasured int) {
	_ = fs.WalkDir(root, name, func(_ string, entry fs.DirEntry, err error) error {
		if err != nil {
			unmeasured++
			return nil
		}
		info, err := entry.Info()
		if err == nil {
			bytes += uint64(info.Sys().(*syscall.Stat_t).Blocks) * 512
		} else {
			unmeasured++
		}
		return nil
	})
	return bytes, unmeasured
}
