package localfs

import (
	"sync"
	"testing"

	"golang.org/x/sys/unix"
)

func attachLateRemovalMount(t *testing.T, target string) func() {
	t.Helper()
	source := t.TempDir()
	var from, to unix.Stat_t
	if err := unix.Stat(source, &from); err != nil {
		t.Fatal(err)
	}
	if err := unix.Stat(target, &to); err != nil {
		t.Fatal(err)
	}
	if from.Dev != to.Dev {
		t.Fatal("the bind fixture needs source and target on the same filesystem")
	}
	if err := unix.Mount(source, target, "", unix.MS_BIND, ""); err != nil {
		t.Fatalf("mount test bind in the private namespace: %v", err)
	}
	detach := sync.OnceFunc(func() {
		if err := unix.Unmount(target, 0); err != nil {
			t.Error(err)
			_ = unix.Unmount(target, unix.MNT_DETACH)
		}
	})
	t.Cleanup(detach)
	return detach
}
