//go:build linux || darwin

package memberfs

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"

	"mycelium/v7/contract"
)

func TestBootstrapFilesystemProbe(t *testing.T) {
	queue, log := t.TempDir(), t.TempDir()
	paths := Paths{Queue: filepath.Join(queue, "queue.db"), Log: filepath.Join(log, "raft.db")}
	for _, tc := range []struct {
		role, dir string
		cause     error
		action    string
	}{
		{"queue", queue, syscall.ENOTSUP, "hard links and user extended attributes"},
		{"log", log, syscall.ENOTSUP, "hard links and user extended attributes"},
		{"queue", queue, syscall.ENOSPC, "free space"},
		{"log", log, syscall.EACCES, "permissions"},
	} {
		t.Run(tc.role+"-"+tc.action, func(t *testing.T) {
			roots, err := paths.open(func(f *os.File, token string) error {
				if filepath.Dir(f.Name()) == tc.dir {
					return tc.cause
				}
				return MarkAttempt(f, token)
			})
			if roots != nil {
				roots.Close()
				t.Fatalf("skipped %s probe", tc.role)
			}
			var hold *BootstrapHold
			if !errors.Is(err, ErrFilesystem) || !errors.Is(err, tc.cause) || !errors.As(err, &hold) ||
				hold.Hold.Code != contract.ReasonStorageDown || hold.Hold.Owner != contract.OwnerOperator ||
				!strings.Contains(hold.Hold.Detail, tc.dir) || !strings.Contains(hold.Hold.Detail, tc.role+" directory") ||
				!strings.Contains(hold.Hold.Detail, tc.cause.Error()) || !strings.Contains(hold.Hold.Next, tc.action) {
				t.Fatalf("misleading %s hold: %v", tc.role, err)
			}
			for _, dir := range []string{queue, log} {
				if files, err := os.ReadDir(dir); err != nil || len(files) != 0 {
					t.Fatalf("probe left files in %q: %v %v", dir, files, err)
				}
			}
		})
	}
}
