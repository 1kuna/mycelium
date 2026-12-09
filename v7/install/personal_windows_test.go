package install

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"mycelium/v7/contract"
	"mycelium/v7/localfs"
)

type interruptWindowsCopy struct {
	context.Context
	copied string
}

func (c interruptWindowsCopy) Err() error {
	if _, err := os.Stat(c.copied); err == nil {
		return context.Canceled
	}
	return c.Context.Err()
}

func TestWindowsInterruptedStorageMove(t *testing.T) {
	drive := os.Getenv("MYCE_TEST_SECOND_VOLUME")
	if drive == "" {
		t.Skip("MYCE_TEST_SECOND_VOLUME must point to a second local NTFS volume")
	}
	root := t.TempDir()
	a, err := localfs.Volume(root)
	if err != nil {
		t.Fatal(err)
	}
	b, err := localfs.Volume(drive)
	if err != nil || a == b {
		t.Fatalf("need two distinct volumes: %v", err)
	}
	other, err := os.MkdirTemp(drive, "myce-move-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(other) })
	src, dst := filepath.Join(root, "old"), filepath.Join(other, "new")
	cfg := filepath.Join(root, "settings.json")
	n := contract.NodeConfig{StateRoot: filepath.Join(src, "data"), WSLDistro: "Mycelium-fixture"}
	n.CacheRoot = filepath.Join(n.StateRoot, "cache")
	vhd := filepath.Join(src, "wsl")
	for _, dir := range []string{n.CacheRoot, vhd} {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	for path, data := range map[string]string{
		filepath.Join(n.StateRoot, "a-first"): "copied before interruption",
		filepath.Join(n.StateRoot, "z-last"):  "copied after interruption",
		filepath.Join(vhd, "ext4.vhdx"):       "dedicated virtual disk fixture",
	} {
		if err := os.WriteFile(path, []byte(data), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	if err := writeJSON(cfg, n); err != nil {
		t.Fatal(err)
	}
	moves := 0
	// Hosted Windows can exercise real NTFS volumes and the native copy
	// journal. Simulate the WSL registration callback on runners without
	// a bootable WSL2 guest.
	distro := windowsDistroMove{
		stop:     func(context.Context, string) error { return nil },
		location: func(string) (string, error) { return vhd, nil },
		move: func(ctx context.Context, _ string, to string) error {
			if err := os.Mkdir(to, 0o700); err != nil {
				return err
			}
			from, dest := filepath.Join(vhd, "ext4.vhdx"), filepath.Join(to, "ext4.vhdx")
			info, err := os.Stat(from)
			if err != nil {
				return err
			}
			if err := copyWindowsFile(ctx, from, dest, info); err != nil {
				return err
			}
			if err := os.RemoveAll(vhd); err != nil {
				return err
			}
			vhd = to
			moves++
			return nil
		},
	}
	first := filepath.Join(dst, "data", "a-first")
	err = moveWindows(interruptWindowsCopy{t.Context(), first}, cfg, n, dst, distro)
	if !errors.Is(err, context.Canceled) || moves != 0 {
		t.Fatalf("first copy should stop before moving the VHD: %v, %d moves", err, moves)
	}
	if _, err := os.Stat(moveFile(cfg)); err != nil {
		t.Fatal("missing move journal:", err)
	}
	if _, err := os.Stat(filepath.Join(n.StateRoot, "z-last")); err != nil {
		t.Fatal("source removed before move committed:", err)
	}
	// The retry verifies existing bytes, so a corrupt partial destination
	// file must be replaced before the only native copy is removed.
	if err := os.WriteFile(first, []byte("damaged"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := moveWindows(t.Context(), cfg, n, dst, distro); err != nil {
		t.Fatal(err)
	}
	if moves != 1 || vhd != filepath.Join(dst, "wsl") {
		t.Fatalf("expected one VHD move to the new drive, got %d", moves)
	}
	for file, want := range map[string]string{
		first: "copied before interruption", filepath.Join(dst, "data", "z-last"): "copied after interruption",
		filepath.Join(vhd, "ext4.vhdx"): "dedicated virtual disk fixture",
	} {
		got, err := os.ReadFile(file)
		if err != nil || string(got) != want {
			t.Fatalf("%s: %q, %v", filepath.Base(file), got, err)
		}
	}
	for _, path := range []string{n.StateRoot, moveFile(cfg)} {
		if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("old state or journal remains: %v", err)
		}
	}
}
