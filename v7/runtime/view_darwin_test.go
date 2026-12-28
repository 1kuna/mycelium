//go:build disposable_view

package runtime

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"os/user"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

// Only the hosted test VM has these two locked accounts. Use the real lease
// and directory setup without installing a signed account rotation helper.
func TestDarwinPrivateView(t *testing.T) {
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	pool := &darwinJobPool{dir: t.TempDir(), uids: []uint32{1<<30 + 1, 1<<30 + 2}}
	image := darwinTestRoot(t)
	check(os.Mkdir(filepath.Join(image, "lib"), 0700))
	file := filepath.Join(image, "lib", "package")
	check(os.WriteFile(file, []byte("original"), 0600))
	check(os.Chmod(file, 0666))
	check(os.WriteFile(filepath.Join(image, "- odd '$* [x]"), nil, 0600))
	check(os.Symlink(file, filepath.Join(image, "outside")))
	check(darwinACL(t.Context(), image, darwinCacheDeny, true))
	check(darwinACL(t.Context(), image, darwinCacheRead, true))
	acl := func(path string) string {
		t.Helper()
		out, err := exec.Command("/bin/ls", "-lde", path).Output()
		check(err)
		_, entries, _ := strings.Cut(string(out), "\n")
		return entries
	}
	sharedACL := acl(file)
	prepare := func(layout string, interrupted bool) (*plan, string) {
		s := darwinTestSpec(t, "")
		d := s.Dirs
		for _, path := range []string{d.Work, d.Scratch, d.Tmp} {
			check(os.Mkdir(path, 0700))
		}
		view := filepath.Join(d.Scratch, layout)
		check(os.MkdirAll(filepath.Dir(view), 0700))
		check(unix.Clonefile(image, view, unix.CLONE_NOFOLLOW))
		// The control subtree gets the original additive grants.
		control := filepath.Join(d.Scratch, "control")
		check(unix.Clonefile(image, control, unix.CLONE_NOFOLLOW))
		input := filepath.Join(d.Scratch, "inputs")
		check(os.Mkdir(input, 0700))
		check(os.WriteFile(filepath.Join(input, "data"), []byte("input"), 0600))
		p := &plan{Dirs: d, Ref: s.Ref, Exe: "/bin/sh", Policy: policy{
			Write: []string{d.Work, d.Tmp, d.Scratch}, Read: []string{view, control}, InputPaths: []string{input},
		}}
		if !darwinFreshClone(t.Context(), d.Scratch, view) || darwinFreshClone(t.Context(), d.Scratch, control) {
			t.Fatal("fresh view classification")
		}
		if interrupted {
			// Only the first file batch completed. Give the control exactly
			// the same starting ACL, then retry both with the real launcher.
			account, err := darwinJobAccount(pool.uids[0])
			check(err)
			worker, err := user.Current()
			check(err)
			for _, root := range []string{view, control} {
				first := filepath.Join(root, "lib", "package")
				check(darwinCloneACL(t.Context(), first, "user:"+account.Username+" allow read,write", "user:"+worker.Username+" allow read,file_inherit,directory_inherit", "user:"+worker.Username+" allow search,directory_inherit"))
			}
			if darwinFreshClone(t.Context(), d.Scratch, view) {
				t.Fatal("partly granted view accepted as fresh")
			}
		}
		defer expectBatchedPermissions(t, s.Ref, !interrupted)()
		check((darwinHost{}).prepJobDirectories(p, pool))
		if darwinFreshClone(t.Context(), d.Scratch, view) {
			t.Fatal("reused view was mistaken for a fresh clone")
		}
		compareACLs := func(left, right string) {
			t.Helper()
			check(filepath.WalkDir(left, func(path string, entry os.DirEntry, err error) error {
				if err != nil {
					t.Fatal(err)
				}
				rel, err := filepath.Rel(left, path)
				if err != nil {
					t.Fatal(err)
				}
				if entry.Type()&os.ModeSymlink != 0 {
					return nil
				}
				if got, want := acl(filepath.Join(right, rel)), acl(path); want == "" || got != want {
					t.Fatalf("%s ACL %q, want %q", rel, got, want)
				}
				return nil
			}))
		}
		compareACLs(control, view)
		return p, view
	}
	a, av := prepare("environment-views/main", false)
	b, bv := prepare("environment-view", false)
	if a.Policy.JobUID == b.Policy.JobUID {
		t.Fatal("expected distinct job accounts")
	}
	for _, pair := range []struct {
		p          *plan
		own, other string
	}{{a, av, bv}, {b, bv, av}} {
		cmd := darwinSudo(pair.p.Policy.JobUser, "/bin/sh", "-eu", "-c", `
test "$(cat "$1/lib/package")" = original
printf changed > "$1/lib/package"
printf temp > "$3/tmp/file"
printf result > "$1/result"
chmod 0400 "$1/result"
test ! -w "$1/result"
test "$(cat "$1/outside")" = original
if (echo write > "$1/outside"); then exit 51; fi
if cat "$2/lib/package"; then exit 52; fi
if (echo write > "$2/lib/package"); then exit 53; fi
test "$(cat "$3/scratch/inputs/data")" = input
if (echo write > "$3/scratch/inputs/data"); then exit 54; fi
`, "check", pair.own, pair.other, pair.p.Dirs.Root)
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("%v: %s", err, out)
		}
		result, err := os.ReadFile(filepath.Join(pair.own, "result"))
		check(err)
		if string(result) != "result" {
			t.Fatal("worker missed output")
		}
	}
	if acl(file) != sharedACL {
		t.Fatal("changed permissions through a symlink")
	}
	for _, p := range []*plan{a, b} {
		check(darwinJobIdle(p.Policy.JobUID))
		check(darwinFenceAttempt(t.Context(), p.Dirs.Root))
		if err := darwinSudo(p.Policy.JobUser, "/bin/cat", filepath.Join(p.Dirs.Tmp, "file")).Run(); err == nil {
			t.Fatal("account still has access after fencing")
		}
		check(os.RemoveAll(p.Dirs.Root))
		for _, outside := range []string{image, pool.dir} {
			out, err := exec.Command("/usr/bin/find", "-P", outside, "-user", p.Policy.JobUser, "-print").Output()
			check(err)
			if len(out) != 0 {
				t.Fatalf("job-owned files outside the attempt: %s", out)
			}
			out, err = exec.Command("/bin/ls", "-led", outside).Output()
			check(err)
			if strings.Contains(string(out), p.Policy.JobUser) {
				t.Fatal("account grant left outside the attempt")
			}
		}
		if err := darwinSudo(p.Policy.JobUser, "/bin/sh", "-c", `test ! -w "$1" && test ! -r "$2" && test ! -w "$2"`, "check", file, pool.dir).Run(); err != nil {
			t.Fatal("unexpected access to worker files after cleanup", err)
		}
	}
	for _, layout := range []string{"environment-views/main", "environment-view"} {
		pool = &darwinJobPool{dir: t.TempDir(), uids: []uint32{1<<30 + 1}}
		p, _ := prepare(layout, true)
		check(darwinFenceAttempt(t.Context(), p.Dirs.Root))
		check(os.RemoveAll(p.Dirs.Root))
	}
}

// Exercise multiple chmod batches with a large image on the same APFS volume.
func TestDarwinViewSetup(t *testing.T) {
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	image := darwinTestRoot(t)
	for i := range 2520 {
		dir := filepath.Join(image, fmt.Sprintf("package-%04d", i))
		check(os.Mkdir(dir, 0700))
		for j := i; j < 34366; j += 2520 {
			check(os.WriteFile(filepath.Join(dir, fmt.Sprintf("- module %d", j)), nil, 0600))
		}
	}
	for _, layout := range []string{"environment-views/main", "environment-view"} {
		var baseline string
		for _, fast := range []bool{false, true} {
			s := darwinTestSpec(t, "")
			d := s.Dirs
			for _, dir := range []string{d.Work, d.Scratch, d.Tmp} {
				check(os.Mkdir(dir, 0700))
			}
			view := filepath.Join(d.Scratch, layout)
			if !fast {
				view = strings.Replace(view, "environment-view", "comparison-view", 1)
			}
			check(os.MkdirAll(filepath.Dir(view), 0700))
			p := &plan{Dirs: d, Ref: s.Ref, Exe: "/bin/sh", Policy: policy{Write: []string{d.Work, d.Tmp, d.Scratch}, Read: []string{view}}}
			pool := &darwinJobPool{dir: t.TempDir(), uids: []uint32{1<<30 + 1}}
			start := time.Now()
			check(unix.Clonefile(image, view, unix.CLONE_NOFOLLOW))
			clone := time.Since(start)
			check((darwinHost{}).prepJobDirectories(p, pool))
			t.Logf("%s fresh=%t clone=%s total=%s", layout, fast, clone, time.Since(start))
			// Both runs have identical sorted trees, apart from the control
			// directory name. Keep one separator per node, including scratch.
			var entries strings.Builder
			nodes := 0
			for _, flags := range []string{"-lde", "-leR"} {
				out, err := exec.Command("/bin/ls", flags, d.Scratch).Output()
				check(err)
				for _, line := range strings.Split(string(out), "\n") {
					if strings.HasPrefix(line, " ") {
						entries.WriteString(line + "\n")
					} else if strings.HasPrefix(line, "d") || strings.HasPrefix(line, "-") {
						entries.WriteString("---\n")
						nodes++
					}
				}
			}
			want := 34366 + 2520
			if nodes < want || !strings.Contains(entries.String(), "allow") {
				t.Fatalf("incomplete ACL listing: %d nodes, want at least %d", nodes, want)
			}
			if !fast {
				baseline = entries.String()
			} else if entries.String() != baseline {
				t.Fatalf("%s: batched ACLs differ from additive grants", layout)
			}
			check(os.RemoveAll(d.Root))
		}
		// Interrupt a real batch after the first file gets an ACL. The partial
		// view must stay behind its private gate and be safe to discard.
		d := darwinTestSpec(t, "").Dirs
		view := filepath.Join(d.Scratch, layout)
		check(os.MkdirAll(filepath.Dir(view), 0700))
		check(unix.Clonefile(image, view, unix.CLONE_NOFOLLOW))
		worker, err := user.Current()
		check(err)
		account, err := darwinJobAccount(1<<30 + 1)
		check(err)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		done := make(chan error, 1)
		go func() {
			done <- darwinCloneACL(ctx, view, "user:"+account.Username+" allow read,write", "user:"+worker.Username+" allow read,file_inherit,directory_inherit", "user:"+worker.Username+" allow search,directory_inherit")
		}()
		first := filepath.Join(view, "package-0000", "- module 0")
		for {
			select {
			case err := <-done:
				t.Fatalf("setup finished before cancellation: %v", err)
			case <-time.After(time.Millisecond):
			}
			out, err := exec.Command("/bin/ls", "-lde", first).Output()
			check(err)
			if strings.Contains(string(out), account.Username) {
				break
			}
		}
		cancel()
		if err := <-done; err == nil {
			t.Fatal("cancelled preparation succeeded")
		}
		if darwinFreshClone(t.Context(), d.Scratch, view) {
			t.Fatal("partially granted clone classified as new")
		}
		if err := darwinSudo(account.Username, "/bin/cat", first).Run(); err == nil {
			t.Fatal("account got through closed gate")
		}
		check(os.RemoveAll(d.Root))
	}
}
