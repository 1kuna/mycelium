package runtime

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"

	"mycelium/v7/localfs"
)

func TestBuildPublicationCopy(t *testing.T) {
	source := t.TempDir()
	if err := os.WriteFile(filepath.Join(source, "python.cfg"), []byte("old"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(source, "payload"), []byte("payload"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("payload", filepath.Join(source, "link")); err != nil {
		t.Fatal(err)
	}
	r := &Runner{cfg: Config{Slice: testSlice()}}
	if err := r.init(); err != nil {
		t.Fatal(err)
	}
	const newConfig = "relocated"
	replacements := map[string][]byte{"python.cfg": []byte(newConfig)}
	dst := filepath.Join(t.TempDir(), "published")
	slice := r.host.(linuxHost).slice
	var charged int64
	err := r.CopyBuildPublication(t.Context(), 2, dst, source, replacements, func(size int64, allocate func() (bool, error)) (bool, error) {
		if slice != "" {
			group := filepath.Join(slice, "env-volume-io-2")
			weight, err := os.ReadFile(filepath.Join(group, "io.weight"))
			if err != nil || strings.TrimSpace(string(weight)) != "default 2" {
				t.Errorf("publication weight = %q, %v", weight, err)
			}
			members, err := os.ReadFile(filepath.Join(group, "cgroup.procs"))
			if err != nil || len(strings.Fields(string(members))) != 1 {
				t.Errorf("expected running publication child in its weighted group, got %q, %v", members, err)
			}
		}
		ok, err := allocate()
		if ok {
			charged += size
		}
		return ok, err
	})
	if err != nil {
		t.Fatal(err)
	}
	for name, want := range map[string]string{"python.cfg": newConfig, "payload": "payload", "link": "payload"} {
		got, err := os.ReadFile(filepath.Join(dst, name))
		if err != nil || string(got) != want {
			t.Errorf("published %s = %q, %v", name, got, err)
		}
	}
	if target, err := os.Readlink(filepath.Join(dst, "link")); err != nil || target != "payload" {
		t.Errorf("published symlink = %q, %v", target, err)
	}
	probe, err := os.CreateTemp(t.TempDir(), "preallocation")
	if err != nil {
		t.Fatal(err)
	}
	defer probe.Close()
	if supported, err := localfs.Preallocate(probe, 4096); err != nil {
		t.Fatal(err)
	} else if supported && charged != int64(len(newConfig)+len("payload")) {
		t.Errorf("charged %d bytes instead of the copied payload sizes", charged)
	}

	refused := filepath.Join(t.TempDir(), "refused")
	err = r.CopyBuildPublication(t.Context(), 2, refused, source, replacements, func(int64, func() (bool, error)) (bool, error) {
		return false, syscall.ENOSPC
	})
	if !errors.Is(err, syscall.ENOSPC) {
		t.Fatalf("reservation refusal = %v, want ENOSPC", err)
	}
	if info, err := os.Stat(filepath.Join(refused, "payload")); err != nil || info.Size() != 0 {
		t.Fatalf("refused publication wrote the payload: %v, %v", info, err)
	}
}
