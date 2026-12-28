package runtime

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"os/user"
	"path/filepath"
	"slices"
	"strconv"
	"syscall"

	"golang.org/x/sys/unix"
)

var darwinPublicTemp = []string{"/private/tmp", "/private/var/tmp"}

func (ledger *darwinRotationLedger) cleanPublicTemp(ctx context.Context, roster []uint32) {
	group, err := user.LookupGroup(darwinJobGroup)
	if err != nil {
		return
	}
	gid, err := strconv.ParseUint(group.Gid, 10, 32)
	if err != nil || gid == 0 {
		return
	}
	paths := make(map[uint32][]string)
	for _, root := range darwinPublicTemp {
		collectDarwinPublicTemp(ctx, root, paths)
	}
	ledger.sweepPublicTemp(ctx, paths, roster, verifyDarwinRetiredUID, func(uid uint32, paths []string) {
		cmd := darwinTempFind(ctx, uid, paths)
		// The sticky parent enforces ownership even if a top-level name
		// gets reused. The child inherits no privileged credentials.
		cmd.SysProcAttr = &syscall.SysProcAttr{Credential: &syscall.Credential{Uid: uid, Gid: uint32(gid)}}
		_ = cmd.Run() // Protected entries remain visible on the next pass.
	})
}

func (ledger *darwinRotationLedger) sweepPublicTemp(ctx context.Context, paths map[uint32][]string, roster []uint32, verify func(uint32) error, clean func(uint32, []string)) {
	for _, account := range ledger.Retired {
		if ctx.Err() != nil {
			return
		}
		uid := account.UID
		owned := paths[uid]
		if len(owned) == 0 || slices.Contains(roster, uid) ||
			ledger.Pending != nil && (ledger.Pending.UID == uid || ledger.Pending.Replacement == uid) || verify(uid) != nil {
			continue
		}
		// Bound argument size even when one job leaves many entries.
		for batch := range slices.Chunk(owned, 128) {
			if ctx.Err() != nil {
				return
			}
			clean(uid, batch)
		}
	}
}

// Scan only the immediate children. Starting find at the selected paths
// keeps it out of other users' trees and avoids rescanning the shared roots.
func collectDarwinPublicTemp(ctx context.Context, path string, paths map[uint32][]string) {
	fd, err := unix.Open(path, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return
	}
	dir := os.NewFile(uintptr(fd), path)
	defer dir.Close()
	var root unix.Stat_t
	if err := unix.Fstat(fd, &root); err != nil || root.Uid != 0 || root.Mode&unix.S_ISVTX == 0 {
		return
	}
	_ = visitDarwinNames(ctx, dir.Readdirnames, func(name string) error {
		var entry unix.Stat_t
		if err := unix.Fstatat(fd, name, &entry, unix.AT_SYMLINK_NOFOLLOW); err != nil {
			if errors.Is(err, unix.ENOENT) {
				return nil
			}
			return err
		}
		if entry.Dev == root.Dev && darwinPublicTempCandidate(entry) {
			paths[entry.Uid] = append(paths[entry.Uid], filepath.Join(path, name))
		}
		return nil
	})
}

func darwinPublicTempCandidate(entry unix.Stat_t) bool {
	// Shared directories and lock files can coordinate active jobs after
	// their original owner retires. Socket and symlink write bits do not
	// grant write access to a directory tree or regular file.
	kind := entry.Mode & unix.S_IFMT
	return entry.Uid >= 1<<30 && entry.Uid < 1<<31 &&
		(entry.Mode&0022 == 0 || kind == unix.S_IFSOCK || kind == unix.S_IFLNK)
}

func darwinTempFind(ctx context.Context, uid uint32, paths []string) *exec.Cmd {
	args := append([]string{"-P", "-x"}, paths...)
	args = append(args, "-uid", strconv.FormatUint(uint64(uid), 10), "-delete")
	cmd := exec.CommandContext(ctx, "/usr/bin/find", args...)
	cmd.Dir, cmd.Env = "/", []string{}
	return cmd
}
