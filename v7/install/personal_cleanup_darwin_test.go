package install

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"mycelium/v7/contract"
)

func TestPersonalCleanupPreservesUnverifiedData(t *testing.T) {
	for _, scenario := range []string{"legacy", "unmarked", "unverifiable filesystem", "missing disk", "replacement", "replaced by link"} {
		t.Run(scenario, func(t *testing.T) {
			l := Layout{Root: t.TempDir(), OS: "darwin", Role: "worker"}
			parent, err := filepath.EvalSymlinks(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			chosen := filepath.Join(parent, "data")
			path := chosen
			if scenario == "legacy" || scenario == "unmarked" {
				if err := os.MkdirAll(l.base(), 0o700); err != nil {
					t.Fatal(err)
				}
				if err := os.Mkdir(chosen, 0o700); err != nil {
					t.Fatal(err)
				}
				if err := os.Symlink(chosen, l.State()); err != nil {
					t.Fatal(err)
				}
				if scenario == "legacy" {
					if err := os.WriteFile(filepath.Join(chosen, personalDataMarker), []byte("Mycelium personal worker data\n"), 0o600); err != nil {
						t.Fatal(err)
					}
				}
			} else {
				if err := linkPersonalData(l, chosen); err != nil {
					t.Fatal(err)
				}
				var err error
				path, err = os.Readlink(l.State())
				if err != nil {
					t.Fatal(err)
				}
			}
			checkPath := path
			switch scenario {
			case "unverifiable filesystem":
				if err := writeJSON(l.personalDataRecord(), map[string]string{path: ""}); err != nil {
					t.Fatal(err)
				}
				if err := linkPersonalData(l, chosen); err != nil {
					t.Fatalf("retrying join on an unverifiable filesystem: %v", err)
				}
			case "missing disk":
				if err := os.Rename(chosen, chosen+".disconnected"); err != nil {
					t.Fatal(err)
				}
				checkPath = filepath.Join(chosen+".disconnected", filepath.Base(path))
			case "replacement", "replaced by link":
				if err := os.Rename(path, path+".original"); err != nil {
					t.Fatal(err)
				}
				if scenario == "replacement" {
					if err := os.Mkdir(path, 0o700); err != nil {
						t.Fatal(err)
					}
				} else {
					checkPath = t.TempDir()
					if err := os.Symlink(checkPath, path); err != nil {
						t.Fatal(err)
					}
				}
			}
			file := filepath.Join(checkPath, "owner.txt")
			if err := os.WriteFile(file, []byte("fixture"), 0o600); err != nil {
				t.Fatal(err)
			}
			cfg := contract.NodeConfig{PersonalApp: true, StateRoot: l.State()}
			var stderr bytes.Buffer
			if err := l.uninstallPersonalData(t.Context(), cfg, &stderr); err != nil {
				t.Fatal(err)
			}
			if err := l.remove(cfg, true); err != nil {
				t.Fatal(err)
			}
			if got, err := os.ReadFile(file); err != nil || string(got) != "fixture" {
				t.Fatalf("owner's file changed: %s, %v", file, err)
			}
			if !strings.Contains(stderr.String(), fmt.Sprintf("%q", path)) {
				t.Fatalf("uninstall did not report the path left behind: %s", &stderr)
			}
			if scenario == "legacy" && !strings.Contains(stderr.String(), "bytes on disk") {
				t.Fatalf("uninstall did not report the size: %s", &stderr)
			}
			if scenario == "unmarked" && strings.Contains(stderr.String(), "bytes on disk") {
				t.Fatalf("uninstall scanned the unmarked directory: %s", &stderr)
			}
			if scenario == "missing disk" && !strings.Contains(stderr.String(), "unavailable") {
				t.Fatalf("uninstall did not report the missing disk: %s", &stderr)
			}
		})
	}
}

type interruptedCleanup struct {
	context.Context
	checks int
}

func (c *interruptedCleanup) Err() error {
	c.checks++
	if c.checks > 1 {
		return context.Canceled
	}
	return nil
}

func TestPersonalCleanupResumesAfterInterruption(t *testing.T) {
	l := Layout{Root: t.TempDir(), OS: "darwin", Role: "worker"}
	chosen := filepath.Join(t.TempDir(), "data")
	if err := linkPersonalData(l, chosen); err != nil {
		t.Fatal(err)
	}
	path, err := os.Readlink(l.State())
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"first", "second"} {
		if err := os.WriteFile(filepath.Join(path, name), []byte("fixture"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	cfg := contract.NodeConfig{PersonalApp: true, StateRoot: l.State()}
	var stderr bytes.Buffer
	ctx := &interruptedCleanup{Context: t.Context()}
	if err := l.uninstallPersonalData(ctx, cfg, &stderr); !errors.Is(err, context.Canceled) {
		t.Fatalf("cleanup did not stop after the first file: %v", err)
	}
	if _, err := os.Lstat(filepath.Join(path, "first")); !os.IsNotExist(err) {
		t.Fatalf("cleanup did not remove the first file: %v", err)
	}
	if _, err := os.Stat(filepath.Join(path, "second")); err != nil {
		t.Fatalf("cleanup did not leave the second file: %v", err)
	}
	if err := l.uninstallPersonalData(t.Context(), cfg, &stderr); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatalf("retry left private worker data: %v", err)
	}
}

func TestPersonalDataMoveKeepsNewOwnership(t *testing.T) {
	l := Layout{Root: t.TempDir(), OS: "darwin", Role: "worker"}
	chosen := filepath.Join(t.TempDir(), "data")
	dst := filepath.Join(t.TempDir(), "data")
	if err := linkPersonalData(l, chosen); err != nil {
		t.Fatal(err)
	}
	old, err := os.Readlink(l.State())
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(old, "cache"), []byte("fixture"), 0o600); err != nil {
		t.Fatal(err)
	}
	var stderr bytes.Buffer
	if err := movePersonalData(t.Context(), l, dst, &stderr); err != nil {
		t.Fatal(err)
	}
	next, err := os.Readlink(l.State())
	if err != nil {
		t.Fatal(err)
	}
	if got, err := os.ReadFile(filepath.Join(next, "cache")); err != nil || string(got) != "fixture" {
		t.Fatalf("move did not preserve worker files: %s, %v", got, err)
	}
	if _, err := os.Stat(old); !os.IsNotExist(err) {
		t.Fatalf("move left the old private directory: %v\n%s", err, &stderr)
	}
	if err := l.uninstallPersonalData(t.Context(), contract.NodeConfig{PersonalApp: true, StateRoot: l.State()}, &stderr); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(next); !os.IsNotExist(err) {
		t.Fatalf("uninstall left moved data: %v\n%s", err, &stderr)
	}
}

func TestPersonalCleanupReadOnlyDirectory(t *testing.T) {
	l := Layout{Root: t.TempDir(), OS: "darwin", Role: "worker"}
	if err := linkPersonalData(l, filepath.Join(t.TempDir(), "data")); err != nil {
		t.Fatal(err)
	}
	dir := filepath.Join(l.State(), "cache")
	if err := os.Mkdir(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "package"), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	outside := t.TempDir()
	if err := os.Chmod(outside, 0o555); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(outside, 0o700) })
	if err := os.Symlink(outside, filepath.Join(dir, "outside")); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(dir, 0o555); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(dir, 0o700) })
	cfg := contract.NodeConfig{PersonalApp: true, StateRoot: l.State()}
	var stderr bytes.Buffer
	if err := l.uninstallPersonalData(t.Context(), cfg, &stderr); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(l.State()); !os.IsNotExist(err) {
		t.Fatalf("worker data remains or is unreadable: %v", err)
	}
	if info, err := os.Stat(outside); err != nil || info.Mode().Perm() != 0o555 {
		t.Fatalf("cleanup changed permissions on the link target: %v, %v", info, err)
	}
}

func TestPersonalCleanupAfterInterruptedMove(t *testing.T) {
	l := Layout{Root: t.TempDir(), OS: "darwin", Role: "worker"}
	if err := linkPersonalData(l, filepath.Join(t.TempDir(), "data")); err != nil {
		t.Fatal(err)
	}
	old, err := os.Readlink(l.State())
	if err != nil {
		t.Fatal(err)
	}
	parent, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	next, err := newPersonalData(parent)
	if err != nil {
		t.Fatal(err)
	}
	if err := l.recordPersonalData(next, old); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(l.State()); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(next, l.State()); err != nil {
		t.Fatal(err)
	}
	// A move interrupted just after switching the link leaves two paths.
	cfg := contract.NodeConfig{PersonalApp: true, StateRoot: l.State()}
	var stderr bytes.Buffer
	if err := l.uninstallPersonalData(t.Context(), cfg, &stderr); err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{old, next} {
		if _, err := os.Stat(path); !os.IsNotExist(err) {
			t.Fatalf("worker data remains at %q: %v", path, err)
		}
	}
}

type launchctlStatus int

func (e launchctlStatus) Error() string { return fmt.Sprintf("launchctl exited with status %d", e) }
func (e launchctlStatus) ExitCode() int { return int(e) }

func TestMacUninstallRequiresOwnerLaunchDomain(t *testing.T) {
	l := Layout{Home: t.TempDir(), OS: "darwin", Role: "worker"}
	if err := writeFile(l.Unit(), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	oldService, oldProbe := Service, installProbe
	t.Cleanup(func() { Service, installProbe = oldService, oldProbe })
	domain := fmt.Sprintf("gui/%d", os.Getuid())
	target := domain + "/local.mycelium.worker"
	Service = func(_ context.Context, name string, args ...string) error {
		if name != "launchctl" || args[0] != "bootout" || args[1] != target {
			t.Fatalf("unexpected service command %s %v", name, args)
		}
		return errors.New("bootout failed")
	}
	for _, tc := range []struct {
		name       string
		serviceErr error
		domainErr  error
	}{
		{name: "service still loaded"},
		{name: "query denied", serviceErr: errors.New("permission denied")},
		{name: "unavailable GUI domain", serviceErr: launchctlStatus(113), domainErr: errors.New("no GUI domain")},
		{name: "confirmed already unloaded", serviceErr: launchctlStatus(113)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			installProbe.output = func(_ context.Context, _ string, args ...string) ([]byte, error) {
				if args[0] != "print" {
					return nil, nil // An unrelated launchctl list may be empty.
				}
				switch args[1] {
				case target:
					return nil, tc.serviceErr
				case domain:
					return nil, tc.domainErr
				default:
					t.Fatalf("checked another launchd domain: %v", args)
					return nil, nil
				}
			}
			err := l.end(t.Context())
			if tc.name == "confirmed already unloaded" {
				if err != nil {
					t.Fatalf("uninstall could not resume as the owner: %v", err)
				}
			} else if err == nil || !strings.Contains(err.Error(), "could not confirm the worker stopped") {
				t.Fatalf("uninstall lacked proof the worker stopped: %v", err)
			}
		})
	}
}

func TestMacUninstallRequiresInstallingAccount(t *testing.T) {
	l := Layout{Home: t.TempDir(), OS: "darwin", Role: "worker"}
	owner, other := os.Getuid(), os.Getuid()+1
	if err := l.requireMacWorkerOwner(owner, owner); err != nil {
		t.Fatalf("the worker account was refused: %v", err)
	}
	for _, ids := range [][2]int{{other, other}, {owner, other}} {
		if err := l.requireMacWorkerOwner(ids[0], ids[1]); err == nil {
			t.Fatalf("allowed a different account to uninstall: %v", ids)
		}
	}
}
