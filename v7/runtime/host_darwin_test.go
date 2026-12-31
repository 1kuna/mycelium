package runtime

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"log"
	"maps"
	"os"
	"os/exec"
	"os/user"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"golang.org/x/sys/unix"
	"mycelium/v7/contract"
	"mycelium/v7/core"
	"mycelium/v7/env"
	"mycelium/v7/files"
	"mycelium/v7/localfs"
	scheduler "mycelium/v7/pour"
)

func TestDarwinLaunchGroupPermissionError(t *testing.T) {
	// Hold both children waitable so the group cannot be reused between checks.
	startCat := func(pgid int) (*launchMember, func()) {
		t.Helper()
		cmd := exec.Command("/bin/cat")
		cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true, Pgid: pgid}
		stdin, err := cmd.StdinPipe()
		if err != nil {
			t.Fatal(err)
		}
		r := &launchMember{cmd: cmd}
		if err := r.start(); err != nil {
			t.Fatal(err)
		}
		r.observeAsync()
		t.Cleanup(func() {
			stdin.Close()
			<-r.done
			if r.observeErr != nil {
				t.Error(r.observeErr)
			}
			cmd.Wait()
		})
		return r, func() { stdin.Close() }
	}
	leader, exitLeader := startCat(0)
	pgid := leader.cmd.Process.Pid
	if launchGroupExiting(pgid) {
		t.Fatal("signal denial on a live leader must fail immediately")
	}
	peer, exitPeer := startCat(pgid)
	exitLeader()
	<-leader.done
	if launchGroupExiting(pgid) || launchGroupGone(pgid, syscall.EPERM) {
		t.Fatal("ignored a permission failure with a live group member")
	}
	leader.checkExit = true
	if !errors.Is(leader.confirmSignals(), syscall.EPERM) {
		t.Fatal("a deferred denial needs proof that every member exited")
	}
	exitPeer()
	<-peer.done
	leader.checkExit = true
	if err := leader.confirmSignals(); err != nil {
		t.Fatalf("zombie-only group failed deferred confirmation: %v", err)
	}
	if err := leader.signal(0); err != nil {
		t.Fatalf("zombie-only group failed the final signal check: %v", err)
	}

	// Early teardown can reach final confirmation before the observer.
	last, exitLast := startCat(0)
	last.checkExit = true
	exitLast()
	if err := last.confirmSignals(); err != nil {
		t.Fatalf("confirmed before the leader became waitable: %v", err)
	}
	select {
	case <-last.done:
	default:
		t.Fatal("confirmation returned before the exit observer")
	}
}

// A renderer that fails leaves its browser behind for a moment. The kernel
// refuses to signal a group whose every member is already exiting, and that
// must not hide how the command ended.
func TestDarwinCommandExitWithDyingHelper(t *testing.T) {
	self, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	for range 10 { // the helper's exit has to be caught under way
		s := spec(t, `RUNTIME_TEST_ROLE=heavy "$HEAVY" >ready & while [ ! -s ready ]; do sleep 0.01; done; kill -9 $!; exit 7`)
		s.Env["HEAVY"] = self
		if e := waitExitOf(t, start(t, New(Config{}), s)); e.Code != 7 || e.Cause != nil {
			t.Fatalf("a failed command was reported as %+v, cause %+v", e, e.Cause)
		}
	}
}

// A process can stay marked as exiting for good, stuck in the kernel. How the
// command ended is reported all the same: nothing waits for it here.
func TestDarwinConfirmsWithoutWaitingForExits(t *testing.T) {
	self, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	for range 50 { // it has to be caught while it is still exiting
		leader := &launchMember{cmd: exec.Command("/usr/bin/true")}
		leader.cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
		if err := leader.start(); err != nil {
			t.Fatal(err)
		}
		leader.observeAsync()
		<-leader.done // and left waitable, which reserves its group
		pgid := leader.cmd.Process.Pid
		helper := exec.Command(self)
		helper.Env = append(os.Environ(), "RUNTIME_TEST_ROLE=heavy")
		helper.SysProcAttr = &syscall.SysProcAttr{Setpgid: true, Pgid: pgid}
		out, err := helper.StdoutPipe()
		if err != nil {
			t.Fatal(err)
		}
		if err := helper.Start(); err != nil {
			t.Fatal(err)
		}
		if _, err := out.Read(make([]byte, 1)); err != nil {
			t.Fatal(err)
		}
		if launchGroupExiting(pgid) {
			t.Fatal("a running helper counted as exiting")
		}
		helper.Process.Kill()
		for !launchGroupExiting(pgid) {
		}
		leader.checkExit = true
		err = leader.confirmSignals()
		caught := !launchGroupGone(pgid, syscall.EPERM)
		helper.Wait()
		leader.cmd.Wait()
		if err != nil {
			t.Fatalf("an exiting helper hid the command's result: %v", err)
		}
		if caught {
			return
		}
	}
	t.Fatal("it waited for the helper every time")
}

func TestRemoveDarwinAttemptConfinesDeletion(t *testing.T) {
	state := t.TempDir()
	uid := uint32(os.Getuid())
	root := filepath.Join(state, "attempts", "job-1")
	if err := os.MkdirAll(root, 0700); err != nil {
		t.Fatal(err)
	}
	retained := filepath.Join(state, "retained")
	if err := os.WriteFile(retained, []byte("keep"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(retained, filepath.Join(root, "outside")); err != nil {
		t.Fatal(err)
	}
	nested := filepath.Join(root, "nested")
	if err := os.Mkdir(nested, 0700); err != nil {
		t.Fatal(err)
	}
	for i := range 130 {
		if err := os.WriteFile(filepath.Join(nested, strconv.Itoa(i)), nil, 0600); err != nil {
			t.Fatal(err)
		}
	}
	locked := filepath.Join(nested, "0")
	if err := os.Link(locked, filepath.Join(nested, "second-link")); err != nil {
		t.Fatal(err)
	}
	if err := unix.Chflags(locked, unix.UF_IMMUTABLE); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = unix.Chflags(locked, 0) })
	if err := os.Link(retained, filepath.Join(nested, "hard-link-outside")); err != nil {
		t.Fatal(err)
	}
	if err := unix.Chflags(retained, unix.UF_IMMUTABLE); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = unix.Chflags(retained, 0) })
	alias := filepath.Join(state, "attempts", "job-2")
	if err := os.Symlink(root, alias); err != nil {
		t.Fatal(err)
	}
	if err := removeDarwinAttempt(root, uid+1); err == nil {
		t.Fatal("helper accepted an attempt parent owned by another user")
	}
	if err := removeDarwinAttempt(alias, uid); err == nil {
		t.Fatal("helper accepted a symlink as an attempt root")
	}
	if err := removeDarwinAttempt(root, uid); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Lstat(root); !os.IsNotExist(err) {
		t.Fatalf("attempt root after removal: %v", err)
	}
	if b, err := os.ReadFile(retained); err != nil || string(b) != "keep" {
		t.Fatalf("retained file after removal: %q, %v", b, err)
	}
	var st unix.Stat_t
	if err := unix.Stat(retained, &st); err != nil || st.Nlink != 1 || st.Flags&unix.UF_IMMUTABLE == 0 {
		t.Fatalf("retained hard link: links=%d flags=%#x err=%v", st.Nlink, st.Flags, err)
	}
}

const darwinTestScratch = "/private/tmp"

func darwinTestRoot(t *testing.T) string {
	t.Helper()
	// UID jobs may need search ACLs on ancestors. The per-user TMPDIR
	// rejects those changes, so put every fixture below a directory we own.
	root, err := os.MkdirTemp(darwinTestScratch, "mycelium-runtime-test-*")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := os.RemoveAll(root); err != nil {
			t.Error(err)
		}
	})
	return root
}

func darwinTestSpec(t *testing.T, script string) contract.ProcessSpec {
	t.Helper()
	return specIn(t, darwinTestRoot(t), script)
}

func requireDisposableDarwinPool(t *testing.T) *darwinJobPool {
	t.Helper()
	// The helper, accounts and lease journal are machine-wide. Only opt in
	// on a disposable Mac or VM whose pool was provisioned for this suite.
	if os.Getenv("MYCE_TEST_DARWIN_DISPOSABLE_POOL") != "1" {
		t.Skip("requires a disposable macOS job pool (MYCE_TEST_DARWIN_DISPOSABLE_POOL=1)")
	}
	pool, err := darwinPool()
	if err != nil {
		t.Fatal(err)
	}
	if pool == nil {
		t.Skip("requires administrator-provisioned macOS job accounts")
	}
	// The launcher grants the job UID access to the test executable too.
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	if !within(darwinTestScratch, canonical(exe)) {
		t.Fatal("build the test executable under /private/tmp (GOTMPDIR=/private/tmp go test ...)")
	}
	return pool
}

func expectBatchedPermissions(t *testing.T, ref contract.AttemptRef, want bool) func() {
	t.Helper()
	var setup logBuf
	previous := log.Writer()
	log.SetOutput(&setup)
	return func() {
		log.SetOutput(previous)
		line := fmt.Sprintf("%s attempt %d applied batched environment permissions", ref.Job, ref.Attempt)
		if strings.Contains(setup.String(), line) != want {
			t.Errorf("expected batched permissions=%t for %v, got %s", want, ref, setup.String())
		}
	}
}

func TestPublicImageReadOnlyInPlainJobs(t *testing.T) {
	state := darwinTestRoot(t)
	images := filepath.Join(state, "cache", "environments", "public", "envs-v2")
	image := filepath.Join(images, "fixture")
	if err := os.MkdirAll(image, 0700); err != nil {
		t.Fatal(err)
	}
	file := filepath.Join(image, "package")
	if err := os.WriteFile(file, []byte("original"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(file, 0666); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(image, 0777); err != nil {
		t.Fatal(err)
	}
	for _, mode := range []struct {
		name          string
		jobUID, clone bool
	}{
		{name: "seatbelt"},
		{name: "seatbelt-clone", clone: true},
		{name: "job-uid", jobUID: true},
		{name: "job-uid-clone", jobUID: true, clone: true},
	} {
		t.Run(mode.name, func(t *testing.T) {
			if mode.jobUID {
				requireDisposableDarwinPool(t)
			}
			cacheRoot := filepath.Join(state, "cache", "environments")
			runner := New(Config{Installed: mode.jobUID, StateRoot: state, Hide: []string{state}, PublicImages: images,
				EnvironmentCache: cacheRoot, EnvironmentEntryParents: env.EnvironmentEntryParents(cacheRoot)})
			if mode.jobUID {
				r := runner.(*Runner)
				if err := r.MigrateEnvironmentCache(t.Context(), func() ([]string, error) { return nil, nil }); err != nil {
					t.Fatal(err)
				}
				if err := r.PublishEnvironment(t.Context(), image, func() error { return nil }); err != nil {
					t.Fatal(err)
				}
			}
			var logs logBuf
			s := darwinTestSpec(t, `
set -eu
test "$(cat "$IMAGE_FILE")" = original
test "$(cat node_modules/package)" = original
if (printf shared > "$IMAGE_FILE"); then exit 51; fi
if /bin/rm "$IMAGE_FILE" 2>/dev/null; then exit 52; fi
if (printf shared > "${IMAGE_FILE%/*}/new") 2>/dev/null; then exit 53; fi
if (printf shared > node_modules/new) 2>/dev/null; then exit 55; fi
if [ -n "${VIRTUAL_ENV:-}" ]; then
    test "$(cat "$VIRTUAL_ENV/package")" = original
    printf private > "$VIRTUAL_ENV/package"
    test "$(cat "$VIRTUAL_ENV/package")" = private
    /bin/mkdir "$VIRTUAL_ENV/new"
    printf new > "$VIRTUAL_ENV/new/file"
    /bin/rm -r "$VIRTUAL_ENV/new"
    printf sealed > "$VIRTUAL_ENV/sealed"
    /bin/chmod 0400 "$VIRTUAL_ENV/sealed"
    test ! -w "$VIRTUAL_ENV/sealed" || exit 54
fi
`)
			if err := os.MkdirAll(s.Dirs.Work, 0700); err != nil {
				t.Fatal(err)
			}
			if err := os.Symlink(image, filepath.Join(s.Dirs.Work, "node_modules")); err != nil {
				t.Fatal(err)
			}
			s.Env["IMAGE_FILE"], s.Logs = file, &logs
			s.PlainPayload = true
			s.ReadRoots = []string{image, filepath.Join(state, "missing-interpreter")}
			if mode.clone {
				if err := os.MkdirAll(s.Dirs.Scratch, 0700); err != nil {
					t.Fatal(err)
				}
				view := filepath.Join(s.Dirs.Scratch, "environment-view")
				if err := unix.Clonefile(image, view, unix.CLONE_NOFOLLOW); err != nil {
					t.Fatal(err)
				}
				s.Env["VIRTUAL_ENV"] = view
				s.ReadRoots = append(s.ReadRoots, view)
			}
			if mode.jobUID && mode.clone {
				defer expectBatchedPermissions(t, s.Ref, true)()
			}
			if exit := waitExitOf(t, start(t, runner, s)); exit.Code != 0 {
				t.Fatalf("write to the published image was not refused: %+v\n%s", exit, logs.String())
			}

		})
		if err := os.WriteFile(file, []byte("original"), 0600); err != nil {
			t.Fatal(err)
		}
	}
}

func TestDarwinCacheEvictionDuringPlainLaunch(t *testing.T) {
	requireDisposableDarwinPool(t)
	for _, kind := range []string{"public-image", "retained-environment"} {
		t.Run(kind, func(t *testing.T) {
			cacheRoot := darwinTestRoot(t)
			images := env.PublicImageRoot(cacheRoot)
			root, evictionRoot := filepath.Join(cacheRoot, "envs-v2"), cacheRoot
			if kind == "public-image" {
				root, evictionRoot = images, filepath.Dir(images)
			}
			kept := filepath.Join(root, "kept")
			if err := os.MkdirAll(kept, 0777); err != nil {
				t.Fatal(err)
			}
			if err := os.Chmod(kept, 0777); err != nil {
				t.Fatal(err)
			}
			payload := filepath.Join(kept, "payload")
			if err := os.WriteFile(payload, []byte("kept"), 0600); err != nil {
				t.Fatal(err)
			}
			if err := os.Chmod(payload, 0666); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(kept, ".myce-env.json"), []byte(`{"key":"kept"}`), 0600); err != nil {
				t.Fatal(err)
			}
			runner := New(Config{Installed: true, EnvironmentCache: cacheRoot, PublicImages: images,
				EnvironmentEntryParents: env.EnvironmentEntryParents(cacheRoot)})
			cache := env.New(cacheRoot, nil, runner)
			if err := cache.PruneRetired(t.Context()); err != nil {
				t.Fatal(err)
			}
			if err := runner.(*Runner).MigrateEnvironmentCache(t.Context(), func() ([]string, error) {
				t.Error("completed migration enumerated the cache again")
				return nil, nil
			}); err != nil {
				t.Fatal(err)
			}

			// An unrelated tree is unreadable while its eviction is pending.
			// A recursive ACL walk of its parent will fail before Record.
			idle := filepath.Join(root, "idle")
			if err := os.Mkdir(idle, 0300); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = os.Chmod(idle, 0700) })
			evict := env.New(evictionRoot, nil, runner)
			s := darwinTestSpec(t, `
set -eu
test "$(/bin/cat "$PAYLOAD")" = kept
if (printf changed > "$PAYLOAD") 2>/dev/null; then exit 51; fi
if /bin/rm "$PAYLOAD" 2>/dev/null; then exit 52; fi
if (printf new > "${PAYLOAD%/*}/new") 2>/dev/null; then exit 53; fi
`)
			s.PlainPayload = true
			s.ReadRoots, s.Env["PAYLOAD"] = []string{kept}, payload
			if kind == "retained-environment" {
				s.ReadOnly = []string{cacheRoot, kept}
			}
			s.Record = func(contract.Custody) error {
				if err := os.Chmod(idle, 0700); err != nil {
					return err
				}
				return evict.Remove(t.Context(), "idle")
			}
			if exit := waitExitOf(t, start(t, runner, s)); exit.Code != 0 {
				t.Fatalf("plain launch during eviction failed: %+v", exit)
			}
			if _, err := os.Stat(idle); !os.IsNotExist(err) {
				t.Fatalf("the idle entry survived eviction: %v", err)
			}
		})
	}
}

func TestDarwinCacheMigrationFailureKeepsSeatbeltUntilRetry(t *testing.T) {
	requireDisposableDarwinPool(t)
	cacheRoot := darwinTestRoot(t)
	partial := filepath.Join(cacheRoot, "downloads")
	if err := os.Mkdir(partial, 0300); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(partial, 0700) })
	tools := filepath.Join(cacheRoot, "tools")
	if err := os.Mkdir(tools, 0700); err != nil {
		t.Fatal(err)
	}
	tool := filepath.Join(tools, "probe")
	if err := os.WriteFile(tool, []byte("#!/bin/sh\nexit 0\n"), 0700); err != nil {
		t.Fatal(err)
	}
	runner := New(Config{Installed: true, EnvironmentCache: cacheRoot, PublicImages: env.PublicImageRoot(cacheRoot),
		EnvironmentEntryParents: env.EnvironmentEntryParents(cacheRoot)})
	cache := env.New(cacheRoot, nil, runner)
	cache.RecoverBuilds(t.Context())
	if err := cache.PruneRetired(t.Context()); err == nil {
		t.Fatal("migration claimed success while an unfinished cache was unreadable")
	}
	before := darwinTestSpec(t, `test "$(/usr/bin/id -u)" -lt 1073741824`)
	before.PlainPayload = true
	if exit := waitExitOf(t, start(t, runner, before)); exit.Code != 0 {
		t.Fatalf("Seatbelt launch during migration failed: %+v", exit)
	}
	// The previous installer settles and the incomplete entry can be evicted.
	if err := os.Chmod(partial, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(partial); err != nil {
		t.Fatal(err)
	}
	if err := cache.PruneRetired(t.Context()); err != nil {
		t.Fatal(err)
	}
	after := darwinTestSpec(t, `test "$(/usr/bin/id -u)" -ge 1073741824 && "$TOOL"`)
	after.PlainPayload = true
	after.ExecRoots, after.Env["TOOL"] = []string{tools}, tool
	if exit := waitExitOf(t, start(t, runner, after)); exit.Code != 0 {
		t.Fatalf("UID launch with an explicit cache tool grant failed: %+v", exit)
	}
}

func TestDarwinCacheMigrationKeepsAbandonedEntryPrivate(t *testing.T) {
	requireDisposableDarwinPool(t)
	cacheRoot := darwinTestRoot(t)
	parent := env.EnvironmentEntryParents(cacheRoot)[0]
	partial := filepath.Join(parent, "interrupted")
	if err := os.MkdirAll(partial, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(partial, "file"), nil, 0644); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(partial, 0311); err != nil {
		t.Fatal(err)
	}
	ready := filepath.Join(parent, "ready")
	if err := os.Mkdir(ready, 0700); err != nil {
		t.Fatal(err)
	}
	marker := filepath.Join(ready, ".myce-env.json")
	if err := os.WriteFile(marker, []byte(`{"key":"ready"}`), 0600); err != nil {
		t.Fatal(err)
	}
	runner := New(Config{Installed: true, EnvironmentCache: cacheRoot, PublicImages: env.PublicImageRoot(cacheRoot),
		EnvironmentEntryParents: env.EnvironmentEntryParents(cacheRoot)})
	cache := env.New(cacheRoot, nil, runner)
	if err := cache.Remove(t.Context(), "interrupted"); err == nil {
		t.Fatal("expected an unreadable, nonempty leftover from eviction")
	}
	leftovers, err := filepath.Glob(filepath.Join(parent, ".evict-*"))
	if err != nil || len(leftovers) != 1 {
		t.Fatalf("eviction did not leave the expected directory: %v", err)
	}
	t.Cleanup(func() { _ = os.Chmod(leftovers[0], 0700) })
	if err := cache.PruneRetired(t.Context()); err != nil {
		t.Fatalf("abandoned eviction blocked migration: %v", err)
	}
	s := darwinTestSpec(t, `
set -eu
test "$(/usr/bin/id -u)" -ge 1073741824
test -r "$READY"
test ! -x "$ABANDONED"
`)
	s.PlainPayload, s.Env["ABANDONED"], s.Env["READY"] = true, leftovers[0], marker
	s.ReadRoots = []string{ready}
	if exit := waitExitOf(t, start(t, runner, s)); exit.Code != 0 {
		t.Fatalf("abandoned cache visible to a UID job: %+v", exit)
	}
}

func TestDarwinCachePublicationProtectsLateSharedPython(t *testing.T) {
	requireDisposableDarwinPool(t)
	cacheRoot := darwinTestRoot(t)
	runner := New(Config{Installed: true, EnvironmentCache: cacheRoot, PublicImages: env.PublicImageRoot(cacheRoot),
		EnvironmentEntryParents: env.EnvironmentEntryParents(cacheRoot)})
	cache := env.New(cacheRoot, nil, runner)
	if err := cache.PruneRetired(t.Context()); err != nil {
		t.Fatal(err)
	}
	staged := darwinTestRoot(t)
	if err := os.Mkdir(filepath.Join(staged, "bin"), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(staged, "bin", "python"), []byte("#!/bin/sh\nprintf late-python\n"), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(filepath.Join(staged, "bin", "python"), 0777); err != nil {
		t.Fatal(err)
	}
	python := filepath.Join(cacheRoot, "python")
	install := filepath.Join(python, "late-python")
	if err := os.Rename(staged, install); err != nil {
		t.Fatal(err)
	}
	bin := filepath.Join(install, "bin", "python")
	act, err := cache.Prepare(t.Context(), contract.EnvRequest{Recipe: contract.EnvironmentRecipe{
		Key: "retained", Build: []string{"/bin/sh", "-ec", `mkdir -p venv/bin; ln -s "$1" venv/bin/python`, "install", bin},
	}})
	if err != nil {
		t.Fatal(err)
	}
	defer cache.Release(act.Key)

	s := darwinTestSpec(t, `
set -eu
test "$(/usr/bin/id -u)" -ge 1073741824
test "$("$PYTHON")" = late-python
if (printf changed > "$INTERPRETER") 2>/dev/null; then exit 51; fi
`)
	s.PlainPayload, s.Env["PYTHON"], s.Env["INTERPRETER"] = true, filepath.Join(act.Dir, "venv", "bin", "python"), bin
	s.ReadRoots = []string{act.Dir, python}
	s.ReadOnly = []string{cacheRoot}
	if exit := waitExitOf(t, start(t, runner, s)); exit.Code != 0 {
		t.Fatalf("retained environment could not run its late interpreter read-only: %+v", exit)
	}
}

func TestDarwinCachePublicationRejectsCredentialAlias(t *testing.T) {
	if _, err := user.LookupGroup(darwinJobGroup); err != nil {
		var missing user.UnknownGroupError
		if errors.As(err, &missing) {
			t.Skip("requires the macOS job group to exercise cache ACL publication")
		}
		t.Fatal(err)
	}
	cacheRoot := darwinTestRoot(t)
	dir := filepath.Join(cacheRoot, "entry")
	nested := filepath.Join(dir, "nested")
	if err := os.MkdirAll(nested, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(nested, "credential"), nil, 0600); err != nil {
		t.Fatal(err)
	}
	alias := filepath.Join(darwinTestRoot(t), "alias")
	if err := os.Symlink(nested, alias); err != nil {
		t.Fatal(err)
	}
	runner := New(Config{Installed: true, EnvironmentCache: cacheRoot, Credentials: []string{filepath.Join(alias, "credential")}}).(*Runner)
	if err := runner.PublishEnvironment(t.Context(), dir, func() error {
		t.Error("credential alias allowed the environment to publish")
		return nil
	}); err == nil || !strings.Contains(err.Error(), "overlaps protected worker storage") {
		t.Fatalf("publication must refuse read grants through a credential alias: %v", err)
	}
}

func TestDarwinCacheMigrationSerializesWithPublication(t *testing.T) {
	requireDisposableDarwinPool(t)
	for _, kind := range []string{"public-image", "retained-environment"} {
		t.Run(kind, func(t *testing.T) {
			cacheRoot := darwinTestRoot(t)
			images := env.PublicImageRoot(cacheRoot)
			runner := New(Config{Installed: true, EnvironmentCache: cacheRoot, PublicImages: images,
				EnvironmentEntryParents: env.EnvironmentEntryParents(cacheRoot)}).(*Runner)
			cache := env.New(cacheRoot, nil, runner)
			stage := filepath.Join(env.EnvironmentEntryParents(cacheRoot)[0], "entry")
			final := stage
			if kind == "public-image" {
				stage = filepath.Join(filepath.Dir(images), "stage")
				final = filepath.Join(images, "entry")
			}
			for _, dir := range []string{stage, filepath.Dir(final)} {
				if err := os.MkdirAll(dir, 0700); err != nil {
					t.Fatal(err)
				}
			}
			if err := os.WriteFile(filepath.Join(stage, "payload"), []byte("published"), 0600); err != nil {
				t.Fatal(err)
			}

			publication, release := make(chan struct{}), make(chan struct{})
			published := make(chan error, 1)
			go func() {
				published <- runner.PublishEnvironment(t.Context(), stage, func() error {
					close(publication)
					<-release
					if err := os.WriteFile(filepath.Join(stage, ".myce-env.json"), []byte(`{"key":"entry"}`), 0600); err != nil {
						return err
					}
					if stage != final {
						return os.Rename(stage, final)
					}
					return nil
				})
			}()
			select {
			case <-publication:
			case err := <-published:
				t.Fatalf("protection failed before publication: %v", err)
			}
			if runner.cacheACL.TryLock() {
				runner.cacheACL.Unlock()
				close(release)
				<-published
				t.Fatal("migration could take its snapshot before publication commits")
			}
			migrating := make(chan struct{})
			migrated := make(chan error, 1)
			go func() {
				close(migrating)
				migrated <- cache.PruneRetired(t.Context())
			}()
			<-migrating
			close(release)
			if err := <-published; err != nil {
				t.Fatal(err)
			}
			if err := <-migrated; err != nil {
				t.Fatal(err)
			}

			s := darwinTestSpec(t, `
set -eu
test "$(/usr/bin/id -u)" -ge 1073741824
test "$(/bin/cat "$PAYLOAD")" = published
`)
			s.PlainPayload = true
			s.Env["PAYLOAD"], s.ReadRoots = filepath.Join(final, "payload"), []string{final}
			if exit := waitExitOf(t, start(t, runner, s)); exit.Code != 0 {
				t.Fatalf("migration interfered with the published entry: %+v", exit)
			}
		})
	}
}

// Model a uv environment whose interpreter and dylib live in a separate
// installation. Let dyld resolve the library before the program starts.
func cachedDarwinInterpreter(t *testing.T, cache, entry string) string {
	t.Helper()
	install := filepath.Join(cache, "python", "selected")
	venv := filepath.Join(entry, "venv", "bin")
	for _, dir := range []string{venv, filepath.Join(install, "bin"), filepath.Join(install, "lib")} {
		if err := os.MkdirAll(dir, 0700); err != nil {
			t.Fatal(err)
		}
	}
	compile := func(source string, args ...string) {
		t.Helper()
		cmd := exec.CommandContext(t.Context(), "/usr/bin/cc", args...)
		cmd.Stdin = strings.NewReader(source)
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("compile cached interpreter fixture: %v\n%s", err, out)
		}
	}
	lib := filepath.Join(install, "lib", "libfixture.dylib")
	bin := filepath.Join(install, "bin", "python3")
	compile("int loaded(void) { return 42; }", "-dynamiclib", "-install_name",
		"@executable_path/../lib/libfixture.dylib", "-o", lib, "-x", "c", "-")
	compile("int loaded(void); int main(void) { return loaded() != 42; }", "-o", bin, lib, "-x", "c", "-")
	link := filepath.Join(venv, "python")
	if err := os.Symlink(bin, link); err != nil {
		t.Fatal(err)
	}
	return link
}

func TestDarwinSeatbeltStagedInputs(t *testing.T) {
	// Protect the fixture as the worker's home even when TMPDIR is outside /Users.
	home := t.TempDir()
	t.Setenv("HOME", home)
	install := filepath.Join(home, ".local", "share", "mycelium")
	state := filepath.Join(install, "worker", "v7")
	cache := filepath.Join(state, "cache", "inputs")
	environments := filepath.Join(state, "cache", "environments")
	parents := env.EnvironmentEntryParents(environments)
	entry := filepath.Join(parents[0], "active")
	interpreter := cachedDarwinInterpreter(t, environments, entry)
	protected := filepath.Join(environments, "python", "selected", "protected")
	otherPython := filepath.Join(environments, "python", "other", "lib", "private")
	otherEnv := filepath.Join(parents[0], "other", "private")
	model := contract.ModelSnapshot{Repo: "fixture/tiny", Revision: strings.Repeat("a", 40)}
	tree := filepath.Join(cache, contract.ModelKey(model))
	credential := filepath.Join(tree, "protected")
	sibling := filepath.Join(cache, "trees", "other", "model.bin")
	foreign := filepath.Join(state, "attempts", "other", "work", "data")
	// Seed a warm snapshot and a cold shared file without contacting a hub.
	denied := []string{credential, protected, sibling, foreign, otherPython, otherEnv}
	for _, path := range append(denied, filepath.Join(tree, "model.bin"), filepath.Join(home, "source")) {
		if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte("fixture"), 0600); err != nil {
			t.Fatal(err)
		}
	}
	s := spec(t, `
set -eu
test "$(cat "$MYCE_MODEL_TINY/model.bin")" = fixture
test "$(cat "$MYCE_INPUT_DATA")" = fixture
for path in "$@"; do
    if cat "$path"; then exit 1; fi
done
if (echo changed > "$MYCE_MODEL_TINY/model.bin"); then exit 2; fi
if (echo changed > "$INTERPRETER"); then exit 3; fi
exec "$INTERPRETER"
`)
	s.Command = append(append(s.Command, "fixture"), denied...)
	s.Env["INTERPRETER"] = interpreter
	s.ReadRoots, s.ExecRoots = []string{entry}, []string{entry}
	stager := files.NewStager(cache, home, nil, nil)
	staged, err := stager.Stage(t.Context(), contract.Launch{
		Models: map[string]contract.ModelSnapshot{"tiny": model},
		SharedInputs: map[string]contract.SharedInput{
			"data": {NAS: "source", SHA256: fmt.Sprintf("%x", sha256.Sum256([]byte("fixture"))), SizeBytes: 7},
		},
	}, s.Dirs.Work)
	if err != nil {
		t.Fatal(err)
	}
	maps.Copy(s.Env, staged.Env)
	s.InputPaths = slices.Sorted(maps.Values(staged.Env))
	var logs logBuf
	s.Isolation, s.Logs = "sandboxed", &logs
	r := New(Config{StateRoot: state, Hide: []string{install}, Credentials: []string{credential, protected},
		EnvironmentCache: environments, EnvironmentEntryParents: parents})
	if exit := waitExitOf(t, start(t, r, s)); exit.Code != 0 || exit.Signaled {
		t.Fatalf("sandboxed input and runtime access: %+v\n%s", exit, logs.String())
	}
}

func TestDarwinSeatbeltDoesNotNest(t *testing.T) {
	probe := []string{sandboxExec, "-p", "(version 1)(allow default)", "/usr/bin/true"}
	cmd := exec.Command(probe[0], probe[1:]...)
	cmd.Env = []string{}
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("Seatbelt probe outside the runner: %v\n%s", err, out)
	}

	for _, c := range []struct {
		name, isolation    string
		installed, payload bool
	}{
		{name: "default", payload: true},
		{name: "unsandboxed", isolation: "unsandboxed", payload: true},
		{name: "sandboxed", isolation: "sandboxed", installed: true, payload: true},
		{name: "ci", isolation: "ci", installed: true, payload: true},
		{name: "extension", installed: true},
	} {
		t.Run(c.name, func(t *testing.T) {
			var logs logBuf
			s := spec(t, "")
			s.Command, s.Isolation, s.Logs = probe, c.isolation, &logs
			s.PlainPayload = c.payload
			e := waitExitOf(t, start(t, New(Config{Installed: c.installed}), s))
			if e.Code != 71 || e.Cause != nil || !strings.Contains(logs.String(), "sandbox_apply: Operation not permitted") {
				t.Fatalf("expected payload's second profile to be refused, got exit %+v\n%s", e, logs.String())
			}
		})
	}
}

func TestDarwinPlainJobIdentity(t *testing.T) {
	requireDisposableDarwinPool(t)
	s := darwinTestSpec(t, `
set -eu
test -z "${MYCE_TOKEN+x}"
if /bin/cat "$CREDENTIAL_PROBE" >/dev/null 2>&1; then exit 10; fi
for file in "$STAGED_FILE" "$STAGED_MODEL/file" "$PRIVATE_DIR/file"; do
    test "$(/bin/cat "$file")" = fixture
    if (printf changed > "$file") 2>/dev/null; then exit 11; fi
    if /bin/rm "$file" 2>/dev/null; then exit 12; fi
done
if /bin/mv "$SCRATCH/inputs" "$SCRATCH/replaced" 2>/dev/null; then exit 13; fi
printf writable > "$SCRATCH/job-file"
/bin/rm "$SCRATCH/job-file"
(
    umask 077
    /bin/mkdir staged/private
    printf 'result\n' > staged/private/output
    /bin/chmod 0400 staged/private/output
    test ! -w staged/private/output || exit 14
    if (printf changed >> staged/private/output) 2>/dev/null; then exit 15; fi
    /bin/chmod 0500 staged/private
)
for dir in "$SCRATCH/private" "$HOME/private-home" "$TMPDIR/private-temp"; do
    /bin/mkdir "$dir"
    printf 'result\n' > "$dir/output"
    /bin/chmod 0400 "$dir/output"
    test ! -w "$dir/output" || exit 16
    if (printf changed > "$dir/output") 2>/dev/null; then exit 17; fi
    /bin/chmod 0500 "$dir"
done
/usr/bin/sandbox-exec -p '(version 1)(allow default)' /usr/bin/true
/bin/ps -o pid= -p "$$" | /usr/bin/awk -v p="$$" '$1 == p { found=1 } END { exit !found }'
/usr/bin/top -l 1 -pid "$$" -stats pid,command | /usr/bin/awk -v p="$$" '$1 == p { found=1 } END { exit !found }'
/usr/bin/perl -MPOSIX=setsid -e '
my $child = fork();
defined $child or die "fork";
if (!$child) { setsid() >= 0 or die "setsid"; sleep 3; exit 1; }
for (1..200) {
    select undef, undef, undef, 0.01;
    if (kill 0, -$child) {
        kill 15, -$child or die "signal group";
        waitpid($child, 0);
        exit (($? & 127) == 15 ? 0 : 1);
    }
}

waitpid($child, 0);
die "group not found";
'
/usr/bin/perl -MPOSIX=setsid -e '
my $parent = fork();
defined $parent or die "fork";
if (!$parent) {
    setsid() >= 0 or die "setsid";
    my $child = fork();
    defined $child or die "fork";
    exit 0 if $child;
    open my $pid, ">", "pids" or die $!;
    print $pid "$$\n";
    close $pid or die $!;
    sleep 30;
}
waitpid($parent, 0);
'
# The job owns what was staged for it, as it does on Linux.
/bin/chmod 0600 staged/input
/usr/bin/touch -t 202001010000 staged/input
/usr/bin/git init -q staged
/usr/bin/git -C staged add input
while [ ! -s pids ]; do /bin/sleep 0.02; done
while [ ! -f "$CHECKPOINT/finish" ]; do /bin/sleep 0.02; done
for marker in .myce-sending.json .myce-accepted.json; do
    test "$(/bin/cat "$CHECKPOINT/$marker")" = fixture
    test ! -w "$CHECKPOINT/$marker"
done
`)
	s.PlainPayload = true
	stagedWork := filepath.Join(s.Dirs.Work, "staged")
	if err := os.MkdirAll(stagedWork, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(stagedWork, "input"), []byte("fixture"), 0644); err != nil {
		t.Fatal(err)
	}
	state := darwinTestRoot(t)
	credential := filepath.Join(state, "fixture-credential")
	shared := filepath.Join(state, "cache")
	stagedFile := filepath.Join(shared, "files", "fixture")
	stagedModel := filepath.Join(shared, "trees", "model")
	private := filepath.Join(s.Dirs.Scratch, "inputs", "trees", "private")
	for _, file := range []string{credential, stagedFile, filepath.Join(stagedModel, "file"), filepath.Join(private, "file")} {
		if err := os.MkdirAll(filepath.Dir(file), 0700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(file, []byte("fixture"), 0600); err != nil {
			t.Fatal(err)
		}
	}
	s.Env["CREDENTIAL_PROBE"] = credential
	s.Env["STAGED_FILE"], s.Env["STAGED_MODEL"], s.Env["PRIVATE_DIR"] = stagedFile, stagedModel, private
	s.Env["SCRATCH"] = s.Dirs.Scratch
	s.Env["TMPDIR"] = s.Dirs.Tmp
	s.Env["CHECKPOINT"] = s.Dirs.Checkpoint
	s.InputPaths = []string{stagedFile, stagedModel, private}
	var logs logBuf
	s.Logs = &logs
	proc := start(t, New(Config{Installed: true, StateRoot: state, Credentials: []string{credential}}), s)
	pidFile := filepath.Join(s.Dirs.Work, "pids")
	done := proc.Done()
	waitFor(t, "a detached child", func() bool {
		select {
		case e := <-done:
			t.Fatalf("job exited before detaching a child: %+v\n%s", e, logs.String())
		default:
		}
		return len(readPids(t, pidFile)) != 0
	})
	pid := readPids(t, pidFile)[0]
	if reading, err := proc.Reading(); err != nil || reading.Footprint["ram"] == 0 {
		t.Fatalf("plain job memory reading %+v: %v", reading, err)
	}
	for _, background := range []bool{true, false} {
		if err := proc.Background(background, 0); err != nil {
			t.Fatal(err)
		}
		if is, err := inBackground(pid); err != nil || is != background {
			t.Fatalf("detached child in the background: %t, want %t: %v", is, background, err)
		}
	}
	for _, marker := range []string{contract.CheckpointSending, contract.CheckpointAccepted} {
		path := filepath.Join(s.Dirs.Checkpoint, marker)
		if err := os.WriteFile(path, []byte("fixture"), 0600); err != nil {
			t.Fatal(err)
		}
		if err := os.Chmod(path, 0644); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(filepath.Join(s.Dirs.Checkpoint, "finish"), nil, 0600); err != nil {
		t.Fatal(err)
	}
	if e := waitExitOf(t, proc); e.Code != 0 {
		t.Fatalf("plain job exit %+v\n%s", e, logs.String())
	}
	if alive(pid) {
		t.Fatalf("detached child %d was not cleaned up", pid)
	}
	privateOutput := filepath.Join(stagedWork, "private")
	if result, err := os.ReadFile(filepath.Join(privateOutput, "output")); err != nil || string(result) != "result\n" {
		t.Fatalf("worker could not collect the private output: %v", err)
	}
	if err := unix.Access(filepath.Join(privateOutput, "output"), unix.W_OK); !errors.Is(err, syscall.EACCES) {
		t.Fatalf("worker has unexpected write access to the sealed output: %v", err)
	}
	if _, err := os.Stat(s.Dirs.Tmp); !os.IsNotExist(err) {
		t.Fatalf("worker could not clean up the private temp: %v", err)
	}
	if err := os.RemoveAll(s.Dirs.Root); err != nil {
		t.Fatalf("worker could not clean up the attempt: %v", err)
	}
}

// The worker launches again when a command could not start, and that launch can
// get another account.
func TestDarwinPlainJobLaunchesAgainInTheSameFolder(t *testing.T) {
	requireDisposableDarwinPool(t)
	s := darwinTestSpec(t, "/bin/chmod 0600 input")
	s.PlainPayload = true
	if err := os.MkdirAll(s.Dirs.Work, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(s.Dirs.Work, "input"), []byte("fixture"), 0644); err != nil {
		t.Fatal(err)
	}
	var logs logBuf
	s.Logs = &logs
	runner := New(Config{Installed: true, StateRoot: darwinTestRoot(t)})
	for launch := range 2 {
		if e := waitExitOf(t, start(t, runner, s)); e.Code != 0 {
			t.Fatalf("launch %d: %+v\n%s", launch+1, e, logs.String())
		}
	}
	if err := os.RemoveAll(s.Dirs.Root); err != nil {
		t.Fatalf("worker could not clean up the attempt: %v", err)
	}
}

func TestDarwinJobGrantsRejectProtectedPaths(t *testing.T) {
	s := spec(t, "")
	secret := filepath.Join(s.Dirs.Root, "Protected", "fixture-credential")
	if err := os.MkdirAll(filepath.Dir(secret), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(secret, nil, 0600); err != nil {
		t.Fatal(err)
	}
	var refusal *contract.CauseError
	for _, read := range []string{filepath.Dir(secret), filepath.Join(s.Dirs.Root, "PROTECTED")} {
		if _, err := os.Stat(read); os.IsNotExist(err) {
			continue // this volume distinguishes the differently spelled name
		}
		s.ReadRoots = []string{read}
		p, err := buildPlan(s, Config{StateRoot: s.Dirs.Root, Credentials: []string{secret}}, "/bin/true", func(bool) bool { return false }, nil)
		if err != nil {
			t.Fatal(err)
		}
		// There is no job account or writable directory. A first ACL
		// mutation would fail with a different error.
		if err := (darwinHost{}).prepJobDirectories(p, nil); !errors.As(err, &refusal) ||
			refusal.Cause.Class != "host" || refusal.Cause.Operation != "launch" || refusal.Cause.Code != contract.CauseDarwinPlainJobIsolation ||
			!strings.Contains(refusal.Cause.Reason, "grant overlaps protected worker storage") {
			t.Fatalf("expected typed launch refusal for %q: %v", read, err)
		}
	}
	t.Run("settlement", func(t *testing.T) {
		clock := contract.NewFakeClock(time.Now())
		ctx := t.Context()
		target := contract.ExecutionTarget{OS: "darwin", Arch: "arm64", Platform: "cpu"}
		queue, err := core.Open(core.Config{
			DB: filepath.Join(t.TempDir(), "queue.db"), Clock: clock, Planner: scheduler.New(),
			Variants: func(contract.Spec, *contract.Extension) ([]contract.Variant, error) {
				return []contract.Variant{{Target: target, CPUCores: 1}}, nil
			},
			Register: func(e contract.Extension) (contract.Extension, error) { return e, nil },
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { queue.Close() })
		job, err := queue.Submit(ctx, contract.SubmitRequest{Spec: contract.Spec{
			Name: "fixture", Project: "fixture", Class: "production", Run: contract.RunSpec{Command: []string{"true"}},
		}})
		if err != nil {
			t.Fatal(err)
		}
		inv := contract.Inventory{Kind: contract.MachineKind{OS: target.OS, Arch: target.Arch, Platforms: []string{target.Platform}},
			LogicalCPUs: 8, RAMBytes: 16 << 30, DarwinJobSlots: 1}
		checkin := func(machine string, attempts ...contract.AttemptReport) []contract.Directive {
			t.Helper()
			r, err := queue.Checkin(ctx, contract.Checkin{Machine: machine, Session: "session", Inventory: &inv, Attempts: attempts,
				Sample: contract.Sample{At: clock.Now(), FreeCPUs: 8, Pools: []contract.Pool{{Name: "ram", CapacityBytes: inv.RAMBytes, FreeBytes: inv.RAMBytes}}},
			})
			if err != nil {
				t.Fatal(err)
			}
			return r.Directives
		}
		tick := func() {
			t.Helper()
			if err := queue.Tick(ctx); err != nil {
				t.Fatal(err)
			}
		}
		checkin("m1")
		tick()
		var ref contract.AttemptRef
		for _, directive := range checkin("m1") {
			if directive.Action == contract.ActStart {
				ref = directive.Ref
			}
		}
		if ref.Job != job.ID {
			t.Fatalf("missing launch offer for %s: %+v", job.ID, ref)
		}
		checkin("m1", contract.AttemptReport{Ref: ref, Phase: contract.PhaseRefused, Cause: &refusal.Cause})
		tick()
		for _, directive := range checkin("m1") {
			if directive.Action == contract.ActStart {
				t.Fatalf("layout refusal was immediately re-offered: %+v", directive.Ref)
			}
		}
		got, err := queue.Job(ctx, job.ID)
		if err != nil {
			t.Fatal(err)
		}
		if got.State != contract.StateQueued || got.InfrastructureRetries != 0 || got.Losses != 0 ||
			got.ExecutionCause == nil || *got.ExecutionCause != refusal.Cause || got.Hold == nil ||
			got.Hold.Code != contract.ReasonRetrying || got.Hold.Owner != contract.OwnerMycelium ||
			got.Hold.Scope != "m1" || got.Hold.By == nil || got.Hold.Clears == "" || got.Hold.Next == "" {
			t.Fatalf("layout refusal did not settle as a machine wait: state=%s retries=%d losses=%d cause=%+v hold=%+v",
				got.State, got.InfrastructureRetries, got.Losses, got.ExecutionCause, got.Hold)
		}
		checkin("m2")
		tick()
		for _, directive := range checkin("m2") {
			if directive.Action == contract.ActStart && directive.Ref.Job == job.ID {
				return
			}
		}
		t.Fatal("layout refusal blocked an eligible peer")
	})
}

func TestDarwinPlainLaunchWithPublishedPixiEnvironment(t *testing.T) {
	requireDisposableDarwinPool(t)
	state := darwinTestRoot(t)
	cache := filepath.Join(state, "environments")
	entry := filepath.Join(env.EnvironmentEntryParents(cache)[0], "pixi-fixture")
	bin := filepath.Join(entry, ".pixi", "envs", "default", "bin")
	private := env.ProjectWheelCache(cache)
	for _, dir := range []string{bin, private} {
		if err := os.MkdirAll(dir, 0700); err != nil {
			t.Fatal(err)
		}
	}
	tool := filepath.Join(bin, "fixture")
	if err := os.WriteFile(tool, []byte("#!/bin/sh\ntest \"$(/usr/bin/id -u)\" -ge 1073741824 && test ! -r \"$PRIVATE_WHEEL\"\n"), 0700); err != nil {
		t.Fatal(err)
	}
	wheel := filepath.Join(private, "fixture.whl")
	if err := os.WriteFile(wheel, nil, 0644); err != nil {
		t.Fatal(err)
	}
	// The directory must be the barrier even with a restrictive test umask.
	if err := os.Chmod(wheel, 0644); err != nil {
		t.Fatal(err)
	}
	cfg := Config{Installed: true, StateRoot: state, EnvironmentCache: cache, PublicImages: env.PublicImageRoot(cache),
		EnvironmentEntryParents: env.EnvironmentEntryParents(cache), PrivateWheelCache: private}
	r := New(cfg).(*Runner)
	if err := r.MigrateEnvironmentCache(t.Context(), func() ([]string, error) { return []string{entry}, nil }); err != nil {
		t.Fatal(err)
	}
	s := darwinTestSpec(t, "")
	s.PlainPayload, s.Command = true, []string{tool}
	s.ReadRoots, s.ExecRoots = []string{entry}, []string{entry}
	s.Env["PRIVATE_WHEEL"] = wheel
	var logs logBuf
	s.Logs = &logs
	if exit := waitExitOf(t, start(t, r, s)); exit.Code != 0 {
		t.Fatalf("migrated Pixi environment did not launch under the job UID: %+v\n%s", exit, logs.String())
	}
}

func TestDarwinSearchGrantsWithPrivateACL(t *testing.T) {
	cache := darwinTestRoot(t)
	private := filepath.Join(cache, "project-wheels")
	if err := os.Mkdir(private, 0700); err != nil {
		t.Fatal(err)
	}
	grants, err := darwinSearchGrants([]string{filepath.Join(cache, "pixi-fixture")})
	if err != nil {
		t.Fatal(err)
	}
	for _, acl := range []string{"", "group:everyone deny write,file_inherit,directory_inherit", "group:everyone allow search"} {
		if acl != "" {
			if err := darwinACL(t.Context(), private, acl, false); err != nil {
				t.Fatal(err)
			}
		}
		info, err := os.Stat(private)
		if err != nil {
			t.Fatal(err)
		}
		allows := acl == "group:everyone allow search"
		if darwinACLCannotGrant(private, info) == allows {
			t.Fatalf("unexpected effective grant for ACL %q", acl)
		}
		// Inside a fleet job the directory itself belongs to a job
		// account. Even an owner-only directory cannot protect it.
		err = darwinCheckSearchGrants(grants, []string{private})
		wantRefused := allows || os.Geteuid() >= 1<<30
		if (err != nil) != wantRefused {
			t.Fatalf("private directory with ACL entry %q: %v", acl, err)
		}
	}
}

func TestDarwinACLRejectsReplacementInode(t *testing.T) {
	path := filepath.Join(darwinTestRoot(t), "private")
	if err := os.Mkdir(path, 0700); err != nil {
		t.Fatal(err)
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(path, path+".old"); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(path, 0700); err != nil {
		t.Fatal(err)
	}
	if darwinACLCannotGrant(path, info) {
		t.Fatal("the replacement's ACL cannot prove the original inode is private")
	}
}

func TestDarwinSearchGrantsKeepExistingJobOutOfCredentials(t *testing.T) {
	requireDisposableDarwinPool(t)
	storage := darwinTestRoot(t)
	if err := os.Chmod(storage, 0700); err != nil {
		t.Fatal(err)
	}
	credential := filepath.Join(storage, "fixture-credential")
	staged := filepath.Join(storage, "staged-input")
	if err := os.WriteFile(credential, nil, 0644); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(credential, 0644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(staged, []byte("staged"), 0600); err != nil {
		t.Fatal(err)
	}
	runner := New(Config{Installed: true, Credentials: []string{credential}})
	first := darwinTestSpec(t, `
set -eu
test ! -r "$CREDENTIAL_PROBE"
: > ready
for probe in mode acl secure; do
    while [ ! -f "$PROBES/$probe" ]; do /bin/sleep 0.02; done
    test ! -r "$CREDENTIAL_PROBE"
    : > "$PROBES/$probe.checked"
done
`)
	first.PlainPayload = true
	first.Env["CREDENTIAL_PROBE"], first.Env["PROBES"] = credential, first.Dirs.Scratch
	active := start(t, runner, first)
	waitFor(t, "first job waiting", func() bool {
		_, err := os.Stat(filepath.Join(first.Dirs.Work, "ready"))
		return err == nil
	})
	next := darwinTestSpec(t, `test "$(/bin/cat "$STAGED_FILE")" = staged`)
	next.PlainPayload = true
	next.InputPaths = []string{staged}
	next.Env["STAGED_FILE"] = staged
	refuse := func() {
		t.Helper()
		proc, err := runner.Start(t.Context(), next)
		if err == nil {
			proc.Kill()
			t.Fatal("search ACL could expose the credential to the running job")
		}
		var refusal *contract.CauseError
		if !errors.As(err, &refusal) || refusal.Cause.Code != contract.CauseDarwinPlainJobIsolation ||
			!strings.Contains(refusal.Cause.Reason, "search grant could expose protected worker storage") {
			t.Fatal(err)
		}
	}
	checkActive := func(probe string) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(first.Dirs.Scratch, probe), nil, 0600); err != nil {
			t.Fatal(err)
		}
		waitFor(t, "credential still private after "+probe, func() bool {
			_, err := os.Stat(filepath.Join(first.Dirs.Scratch, probe+".checked"))
			return err == nil
		})
	}

	refuse()
	checkActive("mode")
	if err := os.Chmod(credential, 0600); err != nil {
		t.Fatal(err)
	}
	if err := darwinACL(t.Context(), credential, "group:"+darwinJobGroup+" allow read", false); err != nil {
		t.Fatal(err)
	}
	refuse()
	checkActive("acl")
	if err := exec.Command("/bin/chmod", "-N", credential).Run(); err != nil {
		t.Fatal(err)
	}
	if exit := waitExitOf(t, start(t, runner, next)); exit.Code != 0 {
		t.Fatalf("second job could not use the staged input: %+v", exit)
	}
	checkActive("secure")
	if exit := waitExitOf(t, active); exit.Code != 0 {
		t.Fatalf("credential became readable in the running job: %+v", exit)
	}
}

func TestDarwinPlainJobAdoptAfterWorkerRestart(t *testing.T) {
	requireDisposableDarwinPool(t)
	testAdoptAfterWorkerRestart(t, darwinTestRoot(t), true)
}

func TestDarwinJobSlotWithheldWhenJournalAndMarkerWritesFail(t *testing.T) {
	uid := uint32(1 << 30)
	pool := &darwinJobPool{uids: []uint32{uid}, dir: t.TempDir()}
	path := pool.leasePath(uid)
	for _, name := range []string{path + ".tmp", path + ".unavailable"} {
		if err := os.Mkdir(name, 0700); err != nil {
			t.Fatal(err)
		}
	}
	t.Cleanup(func() { darwinSlotsUnavailable.Delete(path) })
	err := writeDarwinJobLease(path, darwinJobLease{Key: "fixture"})
	if err == nil {
		t.Fatal("journal write unexpectedly succeeded")
	}
	if err := setDarwinJobAvailability(path, err); err == nil {
		t.Fatal("failed journal write was not reported")
	}
	if err := os.Remove(path + ".unavailable"); err != nil {
		t.Fatal(err)
	}
	if got := len(pool.unavailable()); got != 1 {
		t.Fatalf("check-in counted the failed slot as usable: %d unavailable", got)
	}
	if err := setDarwinJobAvailability(path, nil); err != nil {
		t.Fatal(err)
	}
	if got := len(pool.unavailable()); got != 0 {
		t.Fatalf("repaired slot still unavailable: %d unavailable", got)
	}
}

// Every worker on a Mac takes its accounts from one pool.
func TestDarwinPoolTellsWhatIsLeased(t *testing.T) {
	pool := &darwinJobPool{uids: []uint32{1 << 30, 1<<30 + 1, 1<<30 + 2}, dir: t.TempDir()}
	kept, gone := t.TempDir(), filepath.Join(t.TempDir(), "gone")
	worker := os.Getpid()
	born, err := birthOf(worker)
	if err != nil {
		t.Fatal(err)
	}
	var want []contract.AttemptRef
	for i, root := range []string{kept, gone} {
		ref := contract.AttemptRef{Job: root, Attempt: 1}
		want = append(want, ref)
		lease := darwinJobLease{Key: "k", Ref: ref, Root: root, Temp: "tmp", Worker: worker, WorkerBorn: born}
		if err := writeDarwinJobLease(pool.leasePath(pool.uids[i]), lease); err != nil {
			t.Fatal(err)
		}
		// The worker lives on, but nothing can start any more once its folder has gone.
		if idle, err := lease.canReclaim(); err != nil || idle != (root == gone) {
			t.Fatalf("lease of %s can be reclaimed: %v, %v", root, idle, err)
		}
	}
	if got := pool.leased(); !slices.Equal(got, want) {
		t.Fatalf("leased to %v, want %v", got, want)
	}
}

// Some programs drop the access entry that lets the worker into their files.
func TestDarwinPoolTakesBackAccountWhoseTempItCannotDelete(t *testing.T) {
	const uid = 1<<31 - 2 // nobody's
	root := t.TempDir()
	private := filepath.Join(root, "tmp", "private")
	if err := os.MkdirAll(filepath.Join(private, "file"), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(private, 0); err != nil {
		t.Fatal(err)
	}
	defer os.Chmod(private, 0700)
	pool := &darwinJobPool{dir: t.TempDir(), uids: []uint32{uid}}
	lease := darwinJobLease{Key: "k", Root: root, Temp: "tmp", Worker: 1, WorkerBorn: "gone", Leader: 1, LeaderBorn: "gone"}
	if err := writeDarwinJobLease(pool.leasePath(uid), lease); err != nil {
		t.Fatal(err)
	}
	reset := 0
	if err := pool.repair(func(uint32) error { reset++; return nil }); err != nil || reset != 1 {
		t.Fatalf("repaired with %d resets: %v", reset, err)
	}
	if left := append(pool.unavailable(), pool.leased()...); len(left) != 0 {
		t.Fatalf("still withheld: %v", left)
	}
}

func TestDarwinPoolReplacesAccountAndFencesOldCustody(t *testing.T) {
	pool := requireDisposableDarwinPool(t)
	runner := New(Config{Installed: true})
	if slots, unavailable := runner.(*Runner).DarwinJobSlots(); slots != len(pool.uids) || len(unavailable) != 0 {
		t.Fatalf("reported %d job accounts with %d unavailable for roster of %d", slots, len(unavailable), len(pool.uids))
	}
	first := darwinTestSpec(t, `
set -eu
printf private > "$HOME/myce-fixture"
printf private > "$(/usr/bin/getconf DARWIN_USER_TEMP_DIR)/myce-fixture"
printf private > "$(/usr/bin/getconf DARWIN_USER_CACHE_DIR)/myce-fixture"
printf private > previous-result
`)
	first.PlainPayload = true
	old := start(t, runner, first)
	if e := waitExitOf(t, old); e.Code != 0 {
		t.Fatalf("first attempt: %+v", e)
	}
	if _, err := os.Stat(first.Dirs.Tmp); !os.IsNotExist(err) {
		t.Fatalf("retired attempt's temp still exists: %v", err)
	}
	previousResult := filepath.Join(first.Dirs.Work, "previous-result")
	if data, err := os.ReadFile(previousResult); err != nil || string(data) != "private" {
		t.Fatalf("worker lost access to the retired output: %v", err)
	}

	// The second job owns its work folder, so tell it to finish from elsewhere.
	gate := darwinTestRoot(t)
	if err := os.Chmod(gate, 0755); err != nil {
		t.Fatal(err)
	}
	finished := filepath.Join(gate, "finished")
	second := darwinTestSpec(t, `
set -eu
test ! -e "$HOME/myce-fixture"
test ! -e "$(/usr/bin/getconf DARWIN_USER_TEMP_DIR)/myce-fixture"
test ! -e "$(/usr/bin/getconf DARWIN_USER_CACHE_DIR)/myce-fixture"
test ! -r "$MYCE_FIXTURE_OLDRESULT"
: > started
while [ ! -f "$MYCE_FIXTURE_FINISHED" ]; do /bin/sleep 0.02; done
`)
	second.PlainPayload = true
	second.Env["MYCE_FIXTURE_FINISHED"] = finished
	second.Env["MYCE_FIXTURE_OLDRESULT"] = previousResult
	newRunner := New(Config{Installed: true})
	active := start(t, newRunner, second)
	waitFor(t, "replacement account starts with clean files", func() bool {
		_, err := os.Stat(filepath.Join(second.Dirs.Work, "started"))
		return err == nil
	})
	before, after := old.(*process).plan.Policy, active.(*process).plan.Policy
	if before.JobUID == 0 || after.JobUID == 0 || before.JobUID == after.JobUID || before.JobLease == after.JobLease {
		t.Fatal("consecutive attempts did not get distinct accounts and leases")
	}

	// A re-exec can find the first attempt's custody while the next lease
	// already runs. Neither adoption nor its cleanup may signal the new job.
	stale, err := newRunner.Adopt(t.Context(), old.Custody(), nil, 0)
	if err != nil {
		t.Fatal(err)
	}
	if e := waitExitOf(t, stale); e.Code != 0 {
		t.Fatalf("retired custody lost its recorded exit: %+v", e)
	}
	if len(pool.uids) > 1 {
		concurrent := darwinTestSpec(t, "exit 0")
		concurrent.PlainPayload = true
		// Retirement holds the UID lock while it fences old work. The next start
		// must use an available account without waiting for that lock.
		locked, unlock := make(chan struct{}), make(chan struct{})
		release := sync.OnceFunc(func() { close(unlock) })
		defer release()
		lockResult := make(chan error, 1)
		go func() {
			lockResult <- withDarwinJobLease(pool.dir, after.JobUID, func(string, darwinJobLease) error {
				close(locked)
				<-unlock
				return nil
			})
		}()
		select {
		case <-locked:
		case err := <-lockResult:
			t.Fatalf("could not hold the first account's lock: %v", err)
		}
		sibling := start(t, runner, concurrent)
		release()
		if err := <-lockResult; err != nil {
			t.Fatal(err)
		}
		if sibling.(*process).plan.Policy.JobUID == after.JobUID {
			t.Fatal("overlapping attempts shared a job account")
		}
		if e := waitExitOf(t, sibling); e.Code != 0 {
			t.Fatalf("concurrent leased account: %+v", e)
		}
	}
	if err := os.WriteFile(finished, nil, 0644); err != nil {
		t.Fatal(err)
	}
	if e := waitExitOf(t, active); e.Code != 0 {
		t.Fatalf("the active lease did not survive old custody cleanup: %+v", e)
	}
}

// The outer job already owns the Seatbelt profile. Use a fixture at the
// confiner boundary, as in TestMonitorInheritance, so the real supervisor
// and launcher run without trying to install a second profile.
type fixtureHost struct {
	darwinHost
	tool string
}

func (h fixtureHost) admit(p *plan) error {
	if !p.Background {
		return errors.New("shared host launched a foreground process")
	}
	p.Policy.Tool = h.tool
	return nil
}

func FixtureRunner(t *testing.T) contract.Runner {
	t.Helper()
	tool := filepath.Join(t.TempDir(), "confiner")
	if err := os.WriteFile(tool, []byte("#!/bin/sh\nshift 2\nexec \"$@\"\n"), 0700); err != nil {
		t.Fatal(err)
	}
	r := &Runner{}
	if err := r.init(); err != nil {
		t.Fatal(err)
	}
	r.host = fixtureHost{tool: tool}
	return struct{ contract.Runner }{r}
}

// A process forked while its job was in the background keeps that for good if
// the change back misses it. This job forks all the time. A change can miss one
// that is just starting, which on a busy Mac takes a while, so the worker looks
// again at a later reading, and that has to put it right.
func TestNoProcessStaysInTheBackground(t *testing.T) {
	s := spec(t, `while :; do for i in 1 2 3 4; do (sleep 0.02; sleep 0.02) & done; wait; done`)
	p := start(t, New(Config{}), s).(*process)
	for i := range 20 {
		background := i%2 == 0
		for looks := 1; ; looks++ {
			if err := p.Background(background, 0); err != nil {
				t.Fatal(err)
			}
			time.Sleep(50 * time.Millisecond)
			pids, err := p.g.members()
			if err != nil {
				t.Fatal(err)
			}
			wrong := slices.DeleteFunc(pids, func(pid int) bool {
				is, err := inBackground(pid)
				return err != nil || is == background
			})
			if len(wrong) == 0 {
				break
			}
			if looks == 10 {
				t.Fatalf("change %d: after %d looks these are not in the background as wanted (%t): %v", i, looks, background, wrong)
			}
		}
	}
}

// Four processes in the background got less done than one outside it while
// three fast cores had nothing to do. Those that fit stay there, the same ones
// from one time to the next.
func TestProcessesThatFitStayOutOfTheBackground(t *testing.T) {
	s := spec(t, suiteDeathLoops)
	p := start(t, New(Config{}), s).(*process)
	holdSuiteDeathFixture(t, p)
	outside := func(on bool, keep float64) (busy []int) {
		t.Helper()
		if err := p.Background(on, keep); err != nil {
			t.Fatal(err)
		}
		pids, err := p.g.members()
		if err != nil {
			t.Fatal(err)
		}
		for _, pid := range pids {
			is, err := inBackground(pid)
			if u, _ := procUsage(pid); err == nil && !is && u.cpu > 0.2 {
				busy = append(busy, pid)
			}
		}
		slices.Sort(busy)
		return busy
	}
	for range 2 {
		if _, err := p.Reading(); err != nil {
			t.Fatal(err)
		}
		time.Sleep(1100 * time.Millisecond)
	}
	p.Reading()
	first := outside(true, 3)
	time.Sleep(1100 * time.Millisecond)
	p.Reading()
	if again := outside(true, 3); len(first) != 3 || !slices.Equal(first, again) {
		t.Fatalf("outside the background: %v, then %v, want the same three", first, again)
	}
	if n := outside(true, 0); len(n) != 0 {
		t.Fatalf("still outside: %v", n)
	}
	if n := outside(false, 0); len(n) != 4 {
		t.Fatalf("back: %v, want all four", n)
	}
}

// A process that stayed and kept starting others made every change fail: there
// was always a new one outside the background. The worker tried again at each
// reading, and held the job's lock for a third of the time.
func TestAProcessThatStaysMayStartOthers(t *testing.T) {
	s := spec(t, `while :; do n=0; while [ $n -lt 300 ]; do n=$((n+1)); done; sleep 0.02 & done`)
	p := start(t, New(Config{}), s).(*process)
	for range 3 {
		if _, err := p.Reading(); err != nil {
			t.Fatal(err)
		}
		time.Sleep(1100 * time.Millisecond)
	}
	p.Reading()
	if err := p.Background(true, 1); err != nil {
		t.Fatal(err)
	}
	if stay := p.g.(*sessionGroup).split.stay; len(stay) != 1 {
		t.Fatalf("%d processes stay, want the one that starts the others", len(stay))
	}
}

// A job may put a process in the background itself (taskpolicy -b), and nobody
// else can take that back: the worker once tried for ever, holding the lock
// that stopping the job needs. A process the job has paused stays paused. That
// one pauses itself: macOS drops a stop sent to a process that is just becoming
// another program, as a child the shell has only now started is.
func TestPriorityChangeLeavesTheJobsOwnChoices(t *testing.T) {
	s := spec(t, `taskpolicy -b sleep 33.71 & sh -c 'kill -STOP $$' & wait`)
	p := start(t, New(Config{}), s).(*process)
	count := func(is func(bsdShortInfo) bool) (n int) {
		pids, _ := p.g.members()
		for _, pid := range pids {
			if info, err := shortInfo(pid); err == nil && is(info) {
				n++
			}
		}
		return n
	}
	stopped := func() int { return count(func(i bsdShortInfo) bool { return i.Status == 4 }) } // SSTOP
	waitFor(t, "a paused process and one in the background by its own choice", func() bool {
		return stopped() == 1 && count(func(i bsdShortInfo) bool { return unix.ByteSliceToString(i.Comm[:]) == "sleep" }) == 1
	})
	for _, background := range []bool{true, false} {
		done := make(chan error, 1)
		go func() { done <- p.Background(background, 0) }()
		select {
		case err := <-done:
			if err != nil {
				t.Fatal(err)
			}
		case <-time.After(10 * time.Second):
			t.Fatalf("background %v: still at it after 10 s", background)
		}
		if n := stopped(); n != 1 {
			t.Fatalf("background %v: %d processes paused, want the job's own one", background, n)
		}
	}
}

func TestDarwinGoCacheIsolation(t *testing.T) {
	dir := t.TempDir()
	seed := filepath.Join(dir, localfs.GoCacheSeed)
	if err := os.Mkdir(seed, 0700); err != nil {
		t.Fatal(err)
	}
	write := func(path, value string) {
		t.Helper()
		if err := os.WriteFile(path, []byte(value), 0600); err != nil {
			t.Fatal(err)
		}
	}
	write(filepath.Join(seed, "entry"), "original")
	sum := localfs.GoCacheSum(seed)
	if sum == "" {
		t.Fatal("no cache digest")
	}
	launch := func(production, private bool, extra ...string) string {
		vars := append([]string{contract.EnvEnvironmentDir + "=" + dir, "GOFLAGS=-trimpath -count=1"}, extra...)
		p := &plan{Dirs: contract.AttemptDirs{Tmp: t.TempDir()}, Production: production, PrivateData: private, Members: []member{{Env: vars}}}
		seedDarwinGoCache(p)
		for _, s := range p.Members[0].Env {
			if v, ok := strings.CutPrefix(s, "GOCACHE="); ok {
				if p.goCacheSeeded != (v != "custom") {
					t.Fatal("wrong seed diagnostic")
				}
				return v
			}
		}
		return ""
	}
	if launch(false, false) != "" {
		t.Fatal("used an unpublished cache")
	}
	write(seed+".sum", sum)
	if launch(true, false) != "" || launch(false, true) != "" || launch(false, false, "GOCACHE=custom") != "custom" ||
		launch(false, false, "GOCACHEPROG=custom") != "" {
		t.Fatal("overrode launch policy")
	}
	first := launch(false, false)
	if first == "" {
		t.Fatal("missing private clone")
	}
	write(filepath.Join(first, "entry"), "modified")
	if localfs.GoCacheSum(seed) != sum || localfs.GoCacheSum(launch(false, false)) != sum {
		t.Fatal("job modified the seed or the next job")
	}
	write(filepath.Join(seed, "entry"), "tampered")
	if launch(false, false) != "" {
		t.Fatal("used a damaged cache")
	}
	if err := os.RemoveAll(seed); err != nil {
		t.Fatal(err)
	}
	if launch(false, false) != "" {
		t.Fatal("used a missing cache")
	}
}

func TestDarwinNewWorkerLayout(t *testing.T) {
	requireDisposableDarwinPool(t)
	for _, stray := range []string{"", "worker/service.log", "worker/.DS_Store", ".DS_Store", "worker/old-state.json", "all"} {
		name := stray
		if name == "" {
			name = "private-baseline"
		}
		t.Run(name, func(t *testing.T) {
			home := darwinTestRoot(t)
			root := filepath.Join(home, ".local", "share", "mycelium")
			state := filepath.Join(root, "worker", "v7")
			attempt := filepath.Join(state, "attempt")
			for _, dir := range []string{attempt, filepath.Join(root, "queue"), filepath.Join(state, "other-attempt")} {
				if err := os.MkdirAll(dir, 0700); err != nil {
					t.Fatal(err)
				}
			}
			credential := filepath.Join(root, "worker", "credentials.json")
			queue := filepath.Join(root, "queue", "queue.db")
			other := filepath.Join(state, "other-attempt", "output")
			for path, mode := range map[string]os.FileMode{credential: 0600, queue: 0644, other: 0644} {
				if err := os.WriteFile(path, []byte("private fixture"), mode); err != nil {
					t.Fatal(err)
				}
			}
			s := specIn(t, attempt, `
set -eu
test "$(/usr/bin/id -u)" -ge 1073741824
for file in "$CREDENTIAL" "$QUEUE_DATA" "$OTHER_ATTEMPT" "${STRAY:-}"; do
    if [ -n "$file" ] && /bin/cat "$file" >/dev/null 2>&1; then
        printf 'unexpected read: %s\n' "$file" >&2
        exit 1
    fi
done
printf 'locked job account denied all protected reads\n'
`)
			s.PlainPayload = true
			s.Env["CREDENTIAL"], s.Env["QUEUE_DATA"], s.Env["OTHER_ATTEMPT"] = credential, queue, other
			var strays []string
			switch stray {
			case "":
			case "all":
				strays = []string{"worker/service.log", "worker/.DS_Store", ".DS_Store"}
			default:
				strays = []string{stray}
			}
			for _, name := range strays {
				path := filepath.Join(root, name)
				if err := os.WriteFile(path, []byte("fixture"), 0644); err != nil {
					t.Fatal(err)
				}
				if err := os.Chmod(path, 0644); err != nil {
					t.Fatal(err)
				}
			}
			if len(strays) == 1 {
				s.Env["STRAY"] = filepath.Join(root, strays[0])
			}
			var logs logBuf
			s.Logs = &logs
			r := New(Config{Installed: true, WorkerDir: filepath.Join(root, "worker"), StateRoot: state,
				Hide: []string{root}, Credentials: []string{credential}}).(*Runner)
			if stray == "all" {
				if reason := r.DarwinPlainJobFailure(); reason != "" {
					t.Fatal(reason)
				}
			}
			if exit := waitExitOf(t, start(t, r, s)); exit.Code != 0 {
				t.Fatalf("job exit: %+v\n%s", exit, logs.String())
			}
			if !strings.Contains(logs.String(), "locked job account denied all protected reads") {
				t.Fatalf("missing proof from the job: %s", logs.String())
			}
			t.Log(logs.String())
			if stray == "all" {
				// Use an unsafe ACL on a separate protected fixture. A path
				// refusal must also block availability before a job is offered.
				blocked := filepath.Join(root, "worker", "blocked.json")
				if err := os.WriteFile(blocked, []byte("private fixture"), 0600); err != nil {
					t.Fatal(err)
				}
				if err := darwinACL(t.Context(), blocked, "group:"+darwinJobGroup+" allow read", false); err != nil {
					t.Fatal(err)
				}
				if reason := r.DarwinPlainJobFailure(); !strings.Contains(reason, blocked) {
					t.Fatalf("expected a diagnostic naming the unsafe path, got %q", reason)
				}
				if err := os.Remove(blocked); err != nil {
					t.Fatal(err)
				}
				if reason := r.DarwinPlainJobFailure(); reason != "" {
					t.Fatal(reason)
				}
			}
			for _, name := range strays {
				fixture := filepath.Join(root, name)
				info, err := os.Stat(fixture)
				if err != nil || info.Mode().Perm() != 0600 {
					t.Errorf("%s was not repaired to 0600: %v, %v", name, info, err)
				}
			}
		})
	}
}
