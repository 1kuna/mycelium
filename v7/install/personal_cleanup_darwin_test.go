package install

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/worker"
)

func TestMacPlainUninstallVerifiesCopiesAfterCanceledNow(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	l := Layout{Home: home, OS: "darwin", Role: "worker"}
	s := Setup{Layout: l, Node: contract.NodeConfig{
		Host: "fixture", StateRoot: l.State(), CacheRoot: filepath.Join(l.State(), "cache"),
	}}
	kept := filepath.Join(s.Node.CacheRoot, "inputs", "kept", "only-copy")
	queue := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method + " " + r.URL.Path {
		case "POST /api/workers/fixture/leave", "GET /api/hosts/fixture/maintenance":
			fmt.Fprint(w, "{}")
		case "POST /api/files/leaving":
			fmt.Fprint(w, `{"known":true,"present":false,"only":1}`)
		default:
			t.Errorf("unexpected queue request: %s %s", r.Method, r.URL.Path)
			http.NotFound(w, r)
		}
	}))
	defer queue.Close()
	s.Authorize(queue.URL, "fixture", "")
	for _, err := range []error{
		s.writeAuthority(), writeJSON(l.Config(), s.Node),
		writeFile(l.Unit(), nil, 0o600), writeFile(kept, []byte("keep"), 0o600),
	} {
		if err != nil {
			t.Fatal(err)
		}
	}
	oldService, oldProbe := Service, installProbe
	t.Cleanup(func() { Service, installProbe = oldService, oldProbe })
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	Service = func(context.Context, string, ...string) error {
		cancel() // bootout completes after writing the marker, before removal
		return nil
	}
	installProbe.output = func(ctx context.Context, _ string, _ ...string) ([]byte, error) {
		return nil, ctx.Err()
	}
	if err := uninstallCmd(ctx, []string{"--now"}, io.Discard, io.Discard); !errors.Is(err, context.Canceled) {
		t.Fatalf("forced uninstall did not stop at cancellation: %v", err)
	}
	if !Ending(l.Config()) {
		t.Fatal("missing interrupted-stop marker")
	}
	if err := uninstallCmd(t.Context(), nil, io.Discard, io.Discard); err == nil || !strings.Contains(err.Error(), "only copy") {
		t.Fatalf("plain retry did not verify the retained file: %v", err)
	}
	if got, err := os.ReadFile(kept); err != nil || string(got) != "keep" {
		t.Fatalf("plain retry changed the retained file: %q, %v", got, err)
	}
}

func TestMacQueueUninstallRefusesMountedState(t *testing.T) {
	queueUninstallRefusesMount(t, func(target string) func() {
		image := filepath.Join(t.TempDir(), "test.dmg")
		run := func(args ...string) {
			t.Helper()
			if out, err := exec.Command("/usr/bin/hdiutil", args...).CombinedOutput(); err != nil {
				t.Fatalf("hdiutil %s: %v: %s", args[0], err, out)
			}
		}
		run("create", "-quiet", "-size", "32m", "-fs", "HFS+", "-volname", "QueueTest", image)
		run("attach", "-quiet", "-nobrowse", "-mountpoint", target, image)
		// macOS can briefly hold a new volume open, which fails a plain detach.
		return sync.OnceFunc(func() { run("detach", "-quiet", "-force", target) })
	})
}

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
			if err := l.remove(t.Context(), cfg, true, nil); err != nil {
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
	checks    int
	stopAfter int
}

func (c *interruptedCleanup) Err() error {
	c.checks++
	if c.checks > c.stopAfter {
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
	ctx := &interruptedCleanup{Context: t.Context(), stopAfter: 2}
	if err := l.uninstallPersonalData(ctx, cfg, &stderr); !errors.Is(err, context.Canceled) {
		t.Fatalf("cleanup did not stop after the first file: %v", err)
	}
	if entries, err := os.ReadDir(path); err != nil || len(entries) != 2 || entries[0].Name() != worker.CustodyLockName {
		t.Fatalf("cleanup did not leave the custody lock and one data file: %v, %v", entries, err)
	}
	lock, err := worker.TakeCustody(path)
	if err != nil {
		t.Fatal(err)
	}
	err = l.uninstallPersonalData(t.Context(), cfg, &stderr)
	lock.Close()
	if !errors.Is(err, errWorkerBusy) {
		t.Fatalf("cleanup did not refuse a worker holding custody: %v", err)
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
	if records, err := readPersonalData(l); err != nil || len(records) != 1 || records[next] == "" {
		t.Fatalf("move left the old path in the ownership record: %v, %v", records, err)
	}
	if err := l.uninstallPersonalData(t.Context(), contract.NodeConfig{PersonalApp: true, StateRoot: l.State()}, &stderr); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(next); !os.IsNotExist(err) {
		t.Fatalf("uninstall left moved data: %v\n%s", err, &stderr)
	}
}

func TestPersonalCleanupReadOnlyDirectory(t *testing.T) {
	// Cover every combination of owner bits at each depth and every
	// parent/child pair. Preserve read-all modes seen in real caches.
	modes := []os.FileMode{0o000, 0o100, 0o200, 0o300, 0o444, 0o555, 0o600, 0o700}
	for i, parent := range modes {
		for j, child := range modes {
			deep := modes[i^j]
			for _, interrupted := range []bool{false, true} {
				t.Run(fmt.Sprintf("%03o/%03o/%03o/interrupted=%t", parent, child, deep, interrupted), func(t *testing.T) {
					testPersonalCleanupRestrictedDirectories(t, [3]os.FileMode{parent, child, deep}, interrupted)
				})
			}
		}
	}
}

func testPersonalCleanupRestrictedDirectories(t *testing.T, modes [3]os.FileMode, interrupted bool) {
	t.Helper()
	l := Layout{Root: t.TempDir(), OS: "darwin", Role: "worker"}
	if err := linkPersonalData(l, filepath.Join(t.TempDir(), "data")); err != nil {
		t.Fatal(err)
	}
	dir := filepath.Join(l.State(), "cache")
	sub := filepath.Join(dir, "package")
	deep := filepath.Join(sub, "nested")
	if err := os.MkdirAll(deep, 0o700); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"first", "second"} {
		if err := os.WriteFile(filepath.Join(deep, name), nil, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	outside := t.TempDir()
	if err := os.Chmod(outside, 0o555); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(outside, 0o700) })
	if err := os.Symlink(outside, filepath.Join(dir, "z-outside")); err != nil {
		t.Fatal(err)
	}
	dirs := [3]string{dir, sub, deep}
	for i := len(dirs) - 1; i >= 0; i-- {
		if err := os.Chmod(dirs[i], modes[i]); err != nil {
			t.Fatal(err)
		}
	}
	t.Cleanup(func() {
		for _, dir := range dirs {
			_ = os.Chmod(dir, 0o700)
		}
	})
	cfg := contract.NodeConfig{PersonalApp: true, StateRoot: l.State()}
	if interrupted {
		// Stop near the bottom of the tree. The retry must find the
		// remaining files even if the first pass repaired directory modes.
		ctx := &interruptedCleanup{Context: t.Context(), stopAfter: 5}
		if err := l.uninstallPersonalData(ctx, cfg, io.Discard); !errors.Is(err, context.Canceled) {
			t.Fatalf("cleanup did not reach the interruption: %v", err)
		}
	}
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
	for _, switched := range []bool{false, true} {
		t.Run(fmt.Sprintf("switched=%t", switched), func(t *testing.T) { testPersonalCleanupAfterInterruptedMove(t, switched) })
	}
}

func testPersonalCleanupAfterInterruptedMove(t *testing.T, switched bool) {
	t.Helper()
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
	if err := os.WriteFile(filepath.Join(next, "partial-cache"), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if switched {
		if err := os.Remove(l.State()); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(next, l.State()); err != nil {
			t.Fatal(err)
		}
	}
	// Either side of the atomic switch can leave two destinations.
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
			err := l.end(t.Context(), false)
			if tc.name == "confirmed already unloaded" {
				if err != nil {
					t.Fatalf("uninstall could not resume as the owner: %v", err)
				}
			} else if err == nil || !strings.Contains(err.Error(), "could not confirm the worker stopped") {
				t.Fatalf("uninstall lacked proof the worker stopped: %v", err)
			} else if _, err := os.Stat(l.Unit()); err != nil {
				t.Fatalf("uninstall removed the LaunchAgent without stop proof: %v", err)
			}
		})
	}
}

func TestMacUninstallStopsHelperReloadBeforeStateCleanup(t *testing.T) {
	l := Layout{Home: t.TempDir(), OS: "darwin", Role: "worker"}
	cfg := contract.NodeConfig{StateRoot: l.State()}
	if err := writeJSON(l.Config(), cfg); err != nil {
		t.Fatal(err)
	}
	if err := writeFile(l.Unit(), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	writeExitedAttempt(t, l.State())

	oldService, oldProbe := Service, installProbe
	t.Cleanup(func() { Service, installProbe = oldService, oldProbe })
	var stops, idleChecks int
	Service = func(_ context.Context, name string, args ...string) error {
		stops++
		if name != "launchctl" || len(args) != 2 || args[0] != "bootout" {
			t.Fatalf("unexpected service command %s %v", name, args)
		}
		_, err := os.Stat(l.Unit())
		switch stops {
		case 1:
			if err != nil {
				t.Fatalf("LaunchAgent removed before stopping the worker: %v", err)
			}
		case 2:
			if idleChecks != 1 || !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("second stop must follow an idle check and LaunchAgent removal: %d, %v", idleChecks, err)
			}
		default:
			t.Fatalf("unexpected stop %d", stops)
		}
		return nil
	}
	installProbe.output = func(_ context.Context, name string, _ ...string) ([]byte, error) {
		if name == "/bin/ps" {
			idleChecks++
		}
		return nil, nil
	}
	if err := l.end(t.Context(), false); err != nil {
		t.Fatal(err)
	}
	if stops != 2 || idleChecks != 2 {
		t.Fatalf("expected stop and idle proof after removing the plist, got %d stops and %d idle checks", stops, idleChecks)
	}
	for _, path := range []string{l.Config(), filepath.Join(l.State(), "custody", "fixture-1.json")} {
		if _, err := os.Stat(path); err != nil {
			t.Fatalf("retry data was removed before cleanup: %v", err)
		}
	}
	if err := l.remove(t.Context(), cfg, true, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(l.State()); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("worker state remains after cleanup: %v", err)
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

func TestMacUninstallResumesWithRetiredCustody(t *testing.T) {
	oldService, oldProbe := Service, installProbe
	t.Cleanup(func() { Service, installProbe = oldService, oldProbe })
	Service = func(context.Context, string, ...string) error { return nil }
	installProbe.output = func(context.Context, string, ...string) ([]byte, error) { return nil, nil }

	for _, personal := range []bool{false, true} {
		// Cancellation is checked at the root and five entries, including
		// the retired directory and the job plan.
		const checks = 6
		for stopAfter := 0; stopAfter <= checks; stopAfter++ {
			t.Run(fmt.Sprintf("personal=%t/step=%d", personal, stopAfter), func(t *testing.T) {
				l := Layout{Home: t.TempDir(), OS: "darwin", Role: "worker"}
				if personal {
					if err := linkPersonalData(l, filepath.Join(t.TempDir(), "data")); err != nil {
						t.Fatal(err)
					}
				}
				writeExitedAttempt(t, l.State())
				if err := l.end(t.Context(), false); err != nil {
					t.Fatalf("first stop could not prove the attempt exited: %v", err)
				}
				path, err := filepath.EvalSymlinks(l.State())
				if err != nil {
					t.Fatal(err)
				}
				folder, err := openPersonalFolder(path)
				if err != nil {
					t.Fatal(err)
				}
				ctx := &interruptedCleanup{Context: t.Context(), stopAfter: stopAfter}
				err = folder.remove(ctx)
				folder.Close()
				if stopAfter < checks && !errors.Is(err, context.Canceled) {
					t.Fatalf("expected interruption at step %d, got %v", stopAfter, err)
				}
				if stopAfter == checks && err != nil {
					t.Fatal(err)
				}
				retry, cancel := context.WithTimeout(t.Context(), time.Second)
				defer cancel()
				if err := l.end(retry, false); err != nil {
					t.Fatalf("retry could not prove the worker stopped: %v", err)
				}
				if personal {
					cfg := contract.NodeConfig{PersonalApp: true, StateRoot: l.State()}
					if err := l.uninstallPersonalData(retry, cfg, io.Discard); err != nil {
						t.Fatal(err)
					}
				} else if err := removeMacWorkerState(l.State()); err != nil {
					t.Fatal(err)
				}
				if _, err := os.Stat(path); !os.IsNotExist(err) {
					t.Fatalf("retry left worker data: %v", err)
				}
			})
		}
	}
}

func writeExitedAttempt(t *testing.T, state string) {
	t.Helper()
	ref := contract.AttemptRef{Job: "fixture", Attempt: 1}
	root := filepath.Join(state, "attempts", "fixture-1")
	dirs := contract.AttemptDirs{
		Root: root, Work: filepath.Join(root, "work"), Tmp: filepath.Join(root, "tmp"),
		Checkpoint: filepath.Join(root, "checkpoint"), Scratch: filepath.Join(root, "scratch"),
	}
	// No macOS process can have this PID.
	const pid = 999999
	custody := contract.Custody{Ref: ref, Dirs: dirs, Leader: pid, Birth: "exited", Group: fmt.Sprintf("session:%d", pid)}
	if err := writeJSON(filepath.Join(root, ".myce-plan.json"), map[string]any{"ref": ref, "dirs": dirs}); err != nil {
		t.Fatal(err)
	}
	if err := writeJSON(filepath.Join(state, "custody", "fixture-1.json"), map[string]any{"ref": ref, "dirs": dirs, "custody": custody}); err != nil {
		t.Fatal(err)
	}
}

func TestMacUninstallHeadlessAttachment(t *testing.T) {
	oldService, oldProbe := Service, installProbe
	t.Cleanup(func() { Service, installProbe = oldService, oldProbe })
	Service = func(context.Context, string, ...string) error { return launchctlStatus(112) }
	installProbe.output = func(_ context.Context, name string, args ...string) ([]byte, error) {
		if name == "/bin/launchctl" {
			return nil, launchctlStatus(112)
		}
		return nil, nil
	}
	l := Layout{Home: t.TempDir(), OS: "darwin", Role: "worker"}
	if err := l.end(t.Context(), false); err != nil {
		t.Fatalf("headless foreground attachment could not be stopped: %v", err)
	}
	if err := writeFile(l.Unit(), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := l.end(t.Context(), false); err == nil || !strings.Contains(err.Error(), "Log in") {
		t.Fatalf("headless LaunchAgent uninstall did not say how to retry: %v", err)
	}
}
