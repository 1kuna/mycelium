package runtime

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestDarwinPublicTempFind(t *testing.T) {
	base := t.TempDir()
	tree := filepath.Join(base, "retired", "nested")
	if err := os.MkdirAll(tree, 0700); err != nil {
		t.Fatal(err)
	}
	marker := filepath.Join(tree, "remove")
	target := filepath.Join(base, "link-target")
	for _, path := range []string{marker, target} {
		if err := os.WriteFile(path, []byte("fixture"), 0600); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.Symlink(target, filepath.Join(tree, "link")); err != nil {
		t.Fatal(err)
	}
	uid := uint32(os.Getuid())
	root := filepath.Dir(tree)
	paths := []string{root}
	if output, err := darwinTempFind(t.Context(), uid+1, paths).CombinedOutput(); err != nil {
		t.Fatalf("find another owner: %v: %s", err, output)
	}
	if _, err := os.Stat(marker); err != nil {
		t.Fatalf("different owner touched the tree: %v", err)
	}
	if output, err := darwinTempFind(t.Context(), uid, paths).CombinedOutput(); err != nil {
		t.Fatalf("find fixture owner: %v: %s", err, output)
	}
	if _, err := os.Lstat(root); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("fixture tree survived: %v", err)
	}
	if data, err := os.ReadFile(target); err != nil || string(data) != "fixture" {
		t.Fatalf("link target changed: %q, %v", data, err)
	}
}

func TestDarwinPublicTempSelectsOnlyVerifiedRetiredOwners(t *testing.T) {
	const (
		retired uint32 = 1<<30 + iota
		active
		pending
		replacement
		busy
		unseen
		foreign
	)
	ledger := darwinRotationLedger{
		Pending: &darwinRetiredAccount{UID: pending, Replacement: replacement},
	}
	for _, uid := range []uint32{retired, active, pending, replacement, busy, unseen} {
		ledger.Retired = append(ledger.Retired, darwinRetiredAccount{UID: uid})
	}
	paths := make(map[uint32][]string)
	for _, uid := range []uint32{retired, active, pending, replacement, busy, foreign} {
		paths[uid] = []string{"/fixture"}
	}
	var cleaned []uint32
	ledger.sweepPublicTemp(t.Context(), paths, []uint32{active}, func(uid uint32) error {
		switch uid {
		case retired:
			return nil
		case busy:
			return errors.New("account still in use")
		default:
			t.Fatalf("unexpected UID verification: %d", uid)
			return nil
		}
	}, func(uid uint32, _ []string) {
		cleaned = append(cleaned, uid)
	})
	if len(cleaned) != 1 || cleaned[0] != retired {
		t.Fatalf("cleaned UIDs %v, expected only %d", cleaned, retired)
	}
}
