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
	return rotateDarwinJob(uid, dirs)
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
	st := info.Sys().(*syscall.Stat_t)
	if !info.IsDir() || st.Uid != uid || st.Flags&unix.SF_NOUNLINK == 0 {
		return errors.New("unexpected ownership or system flags on Darwin per-user directory")
	}
	return nil
}

func auditDarwinJobDirectories(uid, peer uint32, dirs []string) ([]darwinResidue, error) {
	var residue []darwinResidue
	for _, dir := range dirs {
		if err := checkDarwinAccountDir(dir, uid); err != nil {
			return nil, err
		}
		left, err := auditDarwinAccountDir(dir, uid, func(probe darwinResidueProbe) error {
			return probeDarwinResidue(peer, probe)
		})
		if err != nil {
			return nil, err
		}
		residue = append(residue, left)
	}
	return residue, nil
}

// Use the directory handle for both the custody check and the audit. T and C
// must themselves bar access by other accounts. The public 0 directory can
// hold both ordinary files and objects protected by macOS data-vault policy.
func auditDarwinAccountDir(dir string, uid uint32, probe func(darwinResidueProbe) error) (darwinResidue, error) {
	root, err := os.OpenRoot(dir)
	if err != nil {
		return darwinResidue{}, err
	}
	defer root.Close()
	info, err := root.Lstat(".")
	if err != nil {
		return darwinResidue{}, err
	}
	st := info.Sys().(*syscall.Stat_t)
	if !info.IsDir() || st.Uid != uid || info.Mode().Perm()&0022 != 0 || !darwinACLCannotGrant(dir, info) {
		return darwinResidue{}, errors.New("cannot establish custody of the retired macOS per-user directory")
	}
	if info.Mode().Perm()&0077 != 0 {
		if filepath.Base(dir) != "0" {
			return darwinResidue{}, errors.New("retired macOS temp or cache directory is accessible to another UID")
		}
		if err := auditDarwinPublicResidue(root, uid, dir, st, probe); err != nil {
			return darwinResidue{}, err
		}
	}
	left := darwinResidue{Parent: dir, Name: ".", Device: st.Dev, Inode: st.Ino}
	left.Bytes, left.Unmeasured = darwinResidueBytes(root.FS(), left.Name)
	return left, nil
}

type darwinResidueTree interface {
	FS() fs.FS
	Lstat(string) (os.FileInfo, error)
}

func auditDarwinPublicResidue(root darwinResidueTree, uid uint32, dir string, st *syscall.Stat_t, probe func(darwinResidueProbe) error) error {
	entries, err := fs.ReadDir(root.FS(), ".")
	if err != nil {
		return err
	}
	request := darwinResidueProbe{Parent: dir, Device: st.Dev, Inode: st.Ino}
	for _, entry := range entries {
		name := entry.Name()
		info, err := root.Lstat(name)
		if errors.Is(err, syscall.EPERM) {
			request.Names = append(request.Names, name)
			continue
		}
		if err != nil {
			return err
		}
		owner := info.Sys().(*syscall.Stat_t).Uid
		if (owner != uid && owner != 0) || (!info.IsDir() && !info.Mode().IsRegular()) ||
			info.Mode().Perm()&0077 != 0 || !darwinACLCannotGrant(filepath.Join(dir, name), info) {
			return errors.New("retired macOS per-user data may be accessible to another UID")
		}
	}
	if len(request.Names) != 0 {
		return probe(request)
	}
	return nil
}

type darwinResidueProbe struct {
	Parent string
	Device int32
	Inode  uint64
	Names  []string
}

func probeDarwinResidue(peer uint32, request darwinResidueProbe) error {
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
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, darwinJobHelper, childArg, "darwin-job-processes", "audit-peer", strconv.FormatUint(uint64(peer), 10))
	cmd.Dir, cmd.Env, cmd.Stdin = "/", []string{}, bytes.NewReader(data)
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
