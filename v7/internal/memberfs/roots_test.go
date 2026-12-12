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
	paths := Paths{Queue: filepath.Join(t.TempDir(), "queue.db"), Log: filepath.Join(t.TempDir(), "raft.db")}
	// TempDir can retain repeated separators that Join cleans from the probe paths.
	queue, log := filepath.Dir(paths.Queue), filepath.Dir(paths.Log)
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
			}, incarnation)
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

func TestBootstrapIdentityProbe(t *testing.T) {
	paths := Paths{Queue: filepath.Join(t.TempDir(), "queue.db"), Log: filepath.Join(t.TempDir(), "raft.db")}
	for _, tc := range []struct {
		role   string
		dir    bool
		cause  error
		action string
	}{
		{"queue", true, ErrVolumeID, "persistent volume ID"},
		{"log", true, ErrBirthTime, "creation times"},
		{"queue", false, ErrBirthTime, "creation times"},
		{"log", false, ErrUnstableIdentity, "Keep the member offline"},
		{"queue", true, ErrUnstableIdentity, "Keep the member offline"},
	} {
		t.Run(tc.role+"-"+tc.action, func(t *testing.T) {
			target := filepath.Dir(paths.Queue)
			if tc.role == "log" {
				target = filepath.Dir(paths.Log)
			}
			seen := false
			roots, err := paths.open(MarkAttempt, func(root *os.Root, name string, info os.FileInfo) (string, error) {
				if root.Name() == target && info.IsDir() == tc.dir {
					if tc.cause != ErrUnstableIdentity {
						return "", tc.cause
					}
					if seen {
						return "changed", nil
					}
					seen = true
				}
				return incarnation(root, name, info)
			})
			if roots != nil {
				roots.Close()
			}
			var hold *BootstrapHold
			if !errors.Is(err, tc.cause) || !errors.As(err, &hold) || hold.Hold.Code != contract.ReasonStorageDown ||
				!strings.Contains(hold.Hold.Detail, target) || !strings.Contains(hold.Hold.Next, tc.action) {
				t.Fatalf("missing identity probe hold for %s: %v", tc.role, err)
			}
			if files, err := os.ReadDir(target); err != nil || len(files) != 0 {
				t.Fatalf("identity probe left files: %v %v", files, err)
			}
		})
	}
}

func TestBootstrapDeviceRenumbering(t *testing.T) {
	volume := [16]byte{1}
	parent := syscall.Stat_t{Dev: 12, Ino: 3}
	file := syscall.Stat_t{Dev: 12, Ino: 42}
	before, err := objectID(volume, &parent, &file, 123, 456)
	if err != nil {
		t.Fatal(err)
	}
	// Simulate remounting the entire volume under another device number.
	parent.Dev, file.Dev = 27, 27
	after, err := objectID(volume, &parent, &file, 123, 456)
	if err != nil || before != after {
		t.Fatalf("device renumbering changed durable identity: %q %q %v", before, after, err)
	}
	if other, err := objectID([16]byte{2}, &parent, &file, 123, 456); err != nil || other == before {
		t.Fatalf("different volume reused identity: %q %v", other, err)
	}
	if other, err := objectID(volume, &parent, &file, 123, 457); err != nil || other == before {
		t.Fatalf("recycled inode reused identity: %q %v", other, err)
	}
	if _, err := objectID([16]byte{}, &parent, &file, 123, 456); !errors.Is(err, ErrVolumeID) {
		t.Fatalf("accepted empty volume ID: %v", err)
	}
	if _, err := objectID(volume, &parent, &file, 0, 0); !errors.Is(err, ErrBirthTime) {
		t.Fatalf("accepted missing birth time: %v", err)
	}
	file.Dev++
	if _, err := objectID(volume, &parent, &file, 123, 456); !errors.Is(err, ErrMemberCopy) {
		t.Fatalf("accepted another live device: %v", err)
	}
	file.Dev, file.Ino = parent.Dev, 0
	if _, err := objectID(volume, &parent, &file, 123, 456); !errors.Is(err, ErrUnstableIdentity) {
		t.Fatalf("accepted missing inode: %v", err)
	}
}
