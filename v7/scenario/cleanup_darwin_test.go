package scenario

import (
	"os/exec"
	"path/filepath"
	"sync"
	"testing"
)

func TestWorkerCleanupPreservesMountedFiles(t *testing.T) {
	checkMountedCleanup(t, func(t *testing.T, target string) func() {
		t.Helper()
		image := filepath.Join(t.TempDir(), "cleanup.dmg")
		for _, args := range [][]string{
			{"create", "-quiet", "-size", "32m", "-fs", "HFS+", "-volname", "CleanupFixture", image},
			{"attach", "-quiet", "-nobrowse", "-mountpoint", target, image},
		} {
			if out, err := exec.CommandContext(t.Context(), "/usr/bin/hdiutil", args...).CombinedOutput(); err != nil {
				t.Fatalf("hdiutil %s: %v: %s", args[0], err, out)
			}
		}
		detach := sync.OnceFunc(func() {
			if out, err := exec.Command("/usr/bin/hdiutil", "detach", "-quiet", target).CombinedOutput(); err != nil {
				if forced, forceErr := exec.Command("/usr/bin/hdiutil", "detach", "-quiet", "-force", target).CombinedOutput(); forceErr != nil {
					t.Errorf("detach failed (%v, %s), then forced detach failed (%v, %s)", err, out, forceErr, forced)
				}
			}
		})
		t.Cleanup(detach)
		return detach
	})
}
