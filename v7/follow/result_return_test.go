//go:build !windows

package follow

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestGuestFailureReceiptOmitsLocalPath(t *testing.T) {
	root := t.TempDir()
	k := &keeper{use: filepath.Join(root, "use")}
	failure := &os.PathError{Op: "open", Path: filepath.Join(root, "generated-plan"), Err: os.ErrNotExist}
	if code := k.fail(failure); code != 125 {
		t.Fatalf("guest failure exit = %d", code)
	}
	data, err := os.ReadFile(k.use)
	if err != nil {
		t.Fatal("missing guest failure receipt")
	}
	var got use
	if err := json.Unmarshal(data, &got); err != nil || got.Cause == nil {
		t.Fatal("invalid guest failure receipt")
	}
	if got.Cause.Code != "guest_failed" || !strings.Contains(got.Cause.Reason, os.ErrNotExist.Error()) {
		t.Fatal("guest failure receipt lost the cause")
	}
	if strings.Contains(got.Cause.Reason, root) {
		t.Fatal("guest failure receipt includes the worker's local path")
	}
}
