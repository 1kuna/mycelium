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
