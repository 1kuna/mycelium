package testhost

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

func TestDetachImageWaitsForAnOpenDisk(t *testing.T) {
	target := t.TempDir()
	detach := MountImage(t, target)
	var st unix.Statfs_t
	if err := unix.Statfs(target, &st); err != nil {
		t.Fatal(err)
	}
	slice := unix.ByteSliceToString(st.Mntfromname[:])
	disk, err := os.Open(slice[:strings.LastIndexByte(slice, 's')])
	if err != nil {
		t.Fatal(err)
	}
	time.AfterFunc(2*time.Second, func() { disk.Close() })
	detach()
	out, err := exec.Command("/usr/bin/hdiutil", "info").Output()
	if err != nil {
		t.Fatal(err)
	}
	if name := filepath.Base(filepath.Dir(target)); strings.Contains(string(out), name) {
		t.Fatalf("the image is still attached:\n%s", out)
	}
}
