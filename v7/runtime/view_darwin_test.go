//go:build disposable_view

package runtime

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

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
	prepare := func() (*plan, string) {
		s := darwinTestSpec(t, "")
		d := s.Dirs
		for _, path := range []string{d.Work, d.Scratch, d.Tmp} {
			check(os.Mkdir(path, 0700))
		}
		view := filepath.Join(d.Scratch, "environment-views", "main")
		check(os.Mkdir(filepath.Dir(view), 0700))
		check(unix.Clonefile(image, view, unix.CLONE_NOFOLLOW))
		check(os.Symlink(file, filepath.Join(view, "outside")))
		// The control subtree gets the original additive grants.
		control := filepath.Join(d.Scratch, "control")
		check(unix.Clonefile(image, control, unix.CLONE_NOFOLLOW))
		input := filepath.Join(d.Scratch, "inputs")
		check(os.Mkdir(input, 0700))
		check(os.WriteFile(filepath.Join(input, "data"), []byte("input"), 0600))
		p := &plan{Dirs: d, Ref: s.Ref, Exe: "/bin/sh", Policy: policy{
			FreshClone: view, Write: []string{d.Work, d.Tmp, d.Scratch}, Read: []string{view, control}, InputPaths: []string{input},
		}}
		check(darwinACL(t.Context(), control, p.Policy.JobUser+" allow "+read, write, append, execute, readattr, writeattr, readextattr, writeextattr, readsecurity, delete, delete_child, true))
		check(darwinACL(t.Context(), control, "user:"+os.Getenv("USER")+" allow read,readattr,readextattr,readsecurity,file_inherit,directory_inherit", true))
		check(darwinDirectoryACL(t.Context(), control, "user:"+os.Getenv("USER")+" allow search,delete_child,add_subdirectory,directory_inherit"))
		check((darwinHost{}).prepJobDirectories(p, pool))
		compareACLs := func(left, right string) {
			t.Helper()
			filepath.WalkDir(left, func(path string, entry os.DirEntry, err error) error {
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
				if got, want := acl(filepath.Join(right, rel)), acl(path); got != want {
					t.Fatalf("%s ACL %q, want %q", rel, got, want)
				}
				return nil
			})
		}
		compareACLs(control, view)
		return p, view
	}
	a, av := prepare()
	b, bv := prepare()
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
		check(os.RemoveAll(p.Dirs.Root))
	}
}
