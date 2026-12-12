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
	var residue []darwinResidue
	for _, dir := range dirs {
		if err := darwinJobIdle(uid); err != nil {
			return err
		}
		left, err := resetDarwinAccountDir(dir, uid)
		if err != nil {
			return err
		}
		if len(left) != 0 {
			if err := sealDarwinRetiredDirectory(dir, uid); err != nil {
				return err
			}
		}
		residue = append(residue, left...)
	}
	if len(residue) == 0 {
		return nil
	}
	return rotateDarwinJob(uid, residue)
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

func sealDarwinRetiredDirectory(dir string, uid uint32) error {
	if err := checkDarwinAccountDir(dir, uid); err != nil {
		return err
	}
	info, err := os.Lstat(dir)
	if err != nil {
		return err
	}
	aclSafe := darwinACLCannotGrant(dir, info)
	if info.Mode().Perm() != 0700 {
		if err := os.Chmod(dir, 0700); err != nil {
			return err
		}
	}
	if aclSafe {
		return nil
	}
	return darwinChmodACL(dir, false, "-N")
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
			left.Bytes, left.Measured = darwinResidueBytes(root, name)
			residue = append(residue, left)
		}
	}
	return residue, nil
}

func darwinResidueBytes(root *os.Root, name string) (uint64, bool) {
	var bytes uint64
	err := fs.WalkDir(root.FS(), name, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		info, err := entry.Info()
		if err == nil {
			bytes += uint64(info.Sys().(*syscall.Stat_t).Blocks) * 512
		}
		return err
	})
	return bytes, err == nil
}
