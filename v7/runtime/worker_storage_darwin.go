package runtime

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"golang.org/x/sys/unix"
	"mycelium/v7/contract"
)

// Repair files in the installed worker's control directory. Do not walk into
// state, caches or other roles. Finder can recreate its metadata while the
// worker is running, so repeat this before granting search as well.
func (h darwinHost) protectWorkerFiles() error {
	if !h.installed || h.workerDir == "" {
		return nil
	}
	entries, err := os.ReadDir(h.workerDir)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	for _, entry := range entries {
		if entry.Type().IsRegular() && entry.Name() != "myce" && entry.Name() != "myce.next" {
			if err := darwinProtectWorkerFile(filepath.Join(h.workerDir, entry.Name())); err != nil {
				return err
			}
		}
	}
	return darwinProtectWorkerFile(filepath.Join(filepath.Dir(h.workerDir), ".DS_Store"))
}

func darwinProtectWorkerFile(path string) error {
	var st unix.Stat_t
	if err := unix.Lstat(path, &st); errors.Is(err, os.ErrNotExist) {
		return nil
	} else if err != nil {
		return &os.PathError{Op: "stat worker control file", Path: path, Err: err}
	}
	if !darwinWorkerFileNeedsPrivacy(st) {
		return nil
	}
	// Change the open inode only. Leave links, special files and extended
	// ACLs alone. The grant check still has to prove the resulting layout.
	fd, err := unix.Open(path, unix.O_RDONLY|unix.O_NONBLOCK|unix.O_NOFOLLOW_ANY|unix.O_CLOEXEC, 0)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err == nil {
		defer unix.Close(fd)
		if err = unix.Fstat(fd, &st); err == nil && darwinWorkerFileNeedsPrivacy(st) {
			err = unix.Fchmod(fd, uint32(st.Mode&0700))
		}
	}
	if err != nil {
		return darwinJobLayoutRefusal(fmt.Sprintf("cannot make worker control file %q private: %v. Make it owner-only and check its ACL", path, err))
	}
	return nil
}

func darwinWorkerFileNeedsPrivacy(st unix.Stat_t) bool {
	return st.Mode&unix.S_IFMT == unix.S_IFREG && st.Nlink == 1 &&
		st.Uid == uint32(os.Geteuid()) && st.Uid < 1<<30 && st.Mode&0077 != 0
}

// DarwinPlainJobFailure checks the storage routes every locked-account job
// uses. It grants no ACLs and never needs to borrow a job account. Per-job
// input and executable paths still go through the full launch check.
func (r *Runner) DarwinPlainJobFailure() string {
	if !r.cfg.Installed || r.cfg.WorkerDir == "" || !darwinPlainJobs() {
		return ""
	}
	if err := r.checkDarwinWorkerStorage(); err != nil {
		var refusal *contract.CauseError
		if errors.As(err, &refusal) {
			return refusal.Cause.Reason
		}
		return fmt.Sprintf("cannot check macOS job storage: %v. Check the worker's access to that path", err)
	}
	return ""
}

func (r *Runner) checkDarwinWorkerStorage() error {
	if err := r.init(); err != nil {
		return err
	}
	h := r.host.(darwinHost)
	if err := h.protectWorkerFiles(); err != nil {
		return err
	}
	state := canonical(r.cfg.StateRoot)
	exe := canonical(r.exe)
	search, err := darwinSearchGrants([]string{exe, filepath.Join(state, "attempts")})
	if err != nil {
		return err
	}
	own := canonicalAll(compact([]string{state, exe, r.cfg.Enclosing}))
	hidden := hideTargets(canonicalAll(compact(r.cfg.Hide)), own)
	return darwinCheckSearchGrants(search, append(hidden, canonicalAll(compact(r.cfg.Credentials))...))
}
