package runtime

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"os"
	"os/exec"
	"os/user"
	"path/filepath"
	"slices"
	"testing"

	"golang.org/x/sys/unix"

	"mycelium/v7/contract"
	"mycelium/v7/procenv"
)

func TestSharedHostACLHelpers(t *testing.T) {
	if len(os.Args) > 2 && os.Args[len(os.Args)-2] == "--" {
		if bg, err := unix.Getpriority(4, 0); err != nil || bg != 1 {
			t.Fatalf("find child background=%d: %v", bg, err)
		}
		return
	}
	self, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	root := t.TempDir()
	for recursive, tool := range map[bool]string{false: "/bin/chmod", true: "/usr/bin/find"} {
		if cmd := darwinACLCommand(t.Context(), root, recursive); cmd.Path != tool {
			t.Fatalf("ordinary ACL command: %v", cmd.Args)
		}
		cmd := darwinACLCommand(procenv.WithBackground(t.Context(), true), root, recursive, "-test.run=^TestSharedHostACLHelpers$", "--")
		if cmd.Path != self || len(cmd.Args) < 4 || cmd.Args[1] != procenv.BackgroundArg || cmd.Args[2] != tool {
			t.Fatalf("shared ACL command: %v", cmd.Args)
		}
		if recursive {
			// Substitute a self-reporting child for chmod under the real find.
			index := slices.Index(cmd.Args, "/bin/chmod")
			if index < 0 {
				t.Fatalf("missing chmod: %v", cmd.Args)
			}
			cmd.Args[index] = self
			cmd.Env = []string{}
			if out, err := cmd.CombinedOutput(); err != nil || !bytes.Contains(out, []byte("PASS")) {
				t.Fatalf("recursive ACL helper: %v: %s", err, out)
			}
		}
	}
}

func TestRecursiveJobACLStaysInsideWorkTree(t *testing.T) {
	work, cache := t.TempDir(), t.TempDir()
	if err := os.Symlink(cache, filepath.Join(work, "node_modules")); err != nil {
		t.Fatal(err)
	}
	account, err := user.Current()
	if err != nil {
		t.Fatal(err)
	}
	principal := "user:" + account.Username
	if err := darwinACL(t.Context(), cache, principal+" deny write", false); err != nil {
		t.Fatal(err)
	}
	acl := func(path string) []byte {
		t.Helper()
		out, err := exec.Command("/bin/ls", "-lde", path).CombinedOutput()
		if err != nil {
			t.Fatalf("read ACL metadata: %v: %s", err, out)
		}
		return out
	}
	before := acl(cache)
	if err := darwinChmodACLContext(t.Context(), work, true, "+a#", "0", principal+" allow write"); err != nil {
		t.Fatal(err)
	}
	if after := acl(cache); !bytes.Equal(after, before) {
		t.Fatalf("writable work ACL changed the linked cache:\nbefore %s\nafter %s", before, after)
	}
	if !bytes.Contains(acl(work), []byte("allow add_file")) {
		t.Fatal("work directory did not receive its write ACL")
	}
	if err := os.Symlink("missing", filepath.Join(work, "dangling")); err != nil {
		t.Fatal(err)
	}
	if err := darwinACL(t.Context(), work, principal+" allow read,readattr,file_inherit,directory_inherit", true); err != nil {
		t.Fatal(err)
	}
}

func enforcers(*testing.T) map[string]contract.Runner {
	if len(Sandboxes()) == 0 {
		return nil
	}
	return map[string]contract.Runner{"seatbelt": New(Config{})}
}

// procEnv reads a same-user process's arguments and environment
// (KERN_PROCARGS2: argc, the executable path, then argv and envp).
func procEnv(pid int) (argv, env []string, err error) {
	b, err := unix.SysctlRaw("kern.procargs2", pid)
	if err != nil {
		return nil, nil, err
	}
	if len(b) < 4 {
		return nil, nil, fmt.Errorf("procargs2 of %d: short", pid)
	}
	argc := int(binary.LittleEndian.Uint32(b))
	b = b[4:]
	i := bytes.IndexByte(b, 0) // the executable path
	if i < 0 {
		return nil, nil, fmt.Errorf("procargs2 of %d: no path", pid)
	}
	b = bytes.TrimLeft(b[i:], "\x00")
	for _, f := range bytes.Split(b, []byte{0}) {
		if len(argv) < argc {
			argv = append(argv, string(f))
			continue
		}
		if len(f) == 0 {
			break
		}
		env = append(env, string(f))
	}
	return argv, env, nil
}

// Vision's accurate text recognizer failed in plain jobs: CoreFoundation
// resolved the account's /var/empty home and could not create its model cache.
func TestPlainJobFrameworkHomeFollowsJobHome(t *testing.T) {
	p := &plan{Dirs: contract.AttemptDirs{Root: "/attempt", Tmp: "/attempt/tmp"}, Members: []member{
		{Env: []string{"HOME=/Users/worker"}},
		{Env: []string{"PATH=/bin"}},
		{Env: []string{"HOME=/custom"}},
		{Env: []string{"HOME=/Users/worker", "CFFIXED_USER_HOME=/own"}},
	}}
	darwinAdjustJobEnvironment(p, "/Users/worker")
	for i, want := range [][]string{
		{"HOME=/attempt/tmp", "CFFIXED_USER_HOME=/attempt/tmp"},
		{"PATH=/bin", "HOME=/attempt/tmp", "CFFIXED_USER_HOME=/attempt/tmp"},
		{"HOME=/custom", "CFFIXED_USER_HOME=/custom"},
		{"HOME=/attempt/tmp", "CFFIXED_USER_HOME=/own"},
	} {
		if !slices.Equal(p.Members[i].Env, want) {
			t.Fatalf("member %d env = %v, want %v", i, p.Members[i].Env, want)
		}
	}
}
