package runtime

import (
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"
)

// A busy machine can take seconds to answer the bubblewrap check. The worker
// must describe itself without waiting, and still use bubblewrap afterwards.
func TestSlowSandboxCheck(t *testing.T) {
	const child = "MYCE_TEST_SLOW_SANDBOX"
	if os.Getenv(child) == "" {
		dir := t.TempDir()
		if err := os.WriteFile(filepath.Join(dir, "bwrap"), []byte("#!/bin/sh\nexec /bin/sleep 5\n"), 0o755); err != nil {
			t.Fatal(err)
		}
		cmd := exec.Command(os.Args[0], "-test.run=^TestSlowSandboxCheck$", "-test.v")
		cmd.Env = append(os.Environ(), child+"=1", "PATH="+dir)
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("%v\n%s", err, out)
		}
		return
	}
	start := time.Now()
	if got := Sandboxes(); len(got) != 0 {
		t.Fatalf("the check answered early: %v", got)
	}
	if waited := time.Since(start); waited > 4*time.Second {
		t.Fatalf("the inventory waited %v for the check", waited)
	}
	if got := sandboxMode().enforcer; got != "bwrap" {
		t.Fatalf("enforcer after a slow check = %q, want bwrap", got)
	}
	if got := Sandboxes(); len(got) != 1 || got[0] != "bwrap" {
		t.Fatalf("inventory after the check = %v, want bwrap", got)
	}
}
