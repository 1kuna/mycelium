package runtime

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"os"
	"os/exec"
	"os/user"
	"path/filepath"
	"testing"

	"golang.org/x/sys/unix"

	"mycelium/v7/contract"
)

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
	if err := darwinACL(cache, principal+" deny write", false); err != nil {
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
	if err := darwinChmodACL(work, true, "+a#", "0", principal+" allow write"); err != nil {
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
	if err := darwinACL(work, principal+" allow read,readattr,file_inherit,directory_inherit", true); err != nil {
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
