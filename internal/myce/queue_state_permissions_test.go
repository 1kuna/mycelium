package myce

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

func TestQueueStateDirectoryUpgrade(t *testing.T) {
	for _, mode := range []os.FileMode{0775, 0300} {
		t.Run(fmt.Sprintf("%04o", mode), func(t *testing.T) {
			testQueueStateDirectoryUpgrade(t, mode)
		})
	}
}

func testQueueStateDirectoryUpgrade(t *testing.T, mode os.FileMode) {
	dir := t.TempDir()
	db := filepath.Join(dir, "queue.db")
	open := func() {
		t.Helper()
		q, err := Open(db, t.TempDir(), RealClock{})
		if err != nil {
			t.Fatal(err)
		}
		if err := q.Close(); err != nil {
			t.Fatal(err)
		}
	}
	open()
	dirs := []string{dir, db + ".uploads", db + ".files", db + ".joining"}
	if err := PrepareStateRoots(dirs...); err != nil {
		t.Fatal(err)
	}
	for _, path := range dirs {
		t.Cleanup(func() { _ = os.Chmod(path, 0700) })
		if err := os.Chmod(path, mode); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.Chmod(db, mode&0666); err != nil {
		t.Fatal(err)
	}
	// The queue service checks every configured root before opening SQLite.
	if err := PrepareStateRoots(dirs...); err != nil {
		t.Fatal(err)
	}
	open()
	for _, path := range append(dirs, db) {
		info, err := os.Stat(path)
		if err != nil {
			t.Fatal(err)
		}
		want := os.FileMode(0700)
		if path == db {
			want = 0600
		}
		if info.Mode().Perm() != want {
			t.Errorf("%s mode = %04o, want %04o", filepath.Base(path), info.Mode().Perm(), want)
		}
	}
}

func TestQueueStateDirectoryResolvedDatabase(t *testing.T) {
	for _, test := range []struct {
		name            string
		existing, chain bool
		reopen          bool
		mode            os.FileMode
	}{
		{name: "existing", existing: true, mode: 0775},
		{name: "new_private", mode: 0700},
		{name: "new_relative_chain", chain: true, mode: 0775},
		{name: "reopen_search_only", reopen: true, mode: 0300},
	} {
		t.Run(test.name, func(t *testing.T) {
			root := t.TempDir()
			configured, target := filepath.Join(root, "configured"), filepath.Join(root, "target")
			path, db := filepath.Join(configured, "queue.db"), filepath.Join(target, "actual.db")
			if err := PrepareStateRoots(configured); err != nil {
				t.Fatal(err)
			}
			if err := os.Mkdir(target, 0700); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = os.Chmod(target, 0700) })
			if test.existing {
				if err := os.WriteFile(db, nil, 0600); err != nil {
					t.Fatal(err)
				}
			}
			destination := db
			if test.chain {
				if err := os.Symlink("target", filepath.Join(root, "alias")); err != nil {
					t.Fatal(err)
				}
				if err := os.Symlink("../alias/actual.db", filepath.Join(configured, "next.db")); err != nil {
					t.Fatal(err)
				}
				destination = "next.db"
			}
			if err := os.Symlink(destination, path); err != nil {
				t.Fatal(err)
			}
			if test.reopen {
				q, err := Open(path, t.TempDir(), RealClock{})
				if err != nil {
					t.Fatal(err)
				}
				if err := q.Close(); err != nil {
					t.Fatal(err)
				}
			}
			if err := os.Chmod(target, test.mode); err != nil {
				t.Fatal(err)
			}
			q, err := Open(path, t.TempDir(), RealClock{})
			if err != nil {
				t.Fatal(err)
			}
			defer q.Close()
			info, err := os.Stat(target)
			if err != nil {
				t.Fatal(err)
			}
			if info.Mode().Perm() != 0700 {
				t.Fatalf("resolved directory mode = %04o, want 0700", info.Mode().Perm())
			}
			for _, file := range []string{db, db + "-wal", db + "-shm"} {
				info, err := os.Stat(file)
				if err != nil {
					t.Fatalf("%s beside resolved database: %v", filepath.Base(file), err)
				}
				if info.Mode().Perm() != 0600 {
					t.Errorf("%s mode = %04o, want 0600", filepath.Base(file), info.Mode().Perm())
				}
			}
		})
	}
}

func TestQueueStateDirectoryACL(t *testing.T) {
	if runtime.GOOS != "darwin" {
		t.Skip("Darwin ACL fixture")
	}
	for _, symlink := range []bool{false, true} {
		name := "configured_parent"
		if symlink {
			name = "resolved_parent"
		}
		t.Run(name, func(t *testing.T) {
			target := t.TempDir()
			db := filepath.Join(target, "actual.db")
			path := db
			if symlink {
				configured := t.TempDir()
				if err := PrepareStateRoots(configured); err != nil {
					t.Fatal(err)
				}
				path = filepath.Join(configured, "queue.db")
				if err := os.Symlink(db, path); err != nil {
					t.Fatal(err)
				}
			}
			if output, err := exec.Command("/bin/chmod", "+a", "everyone allow list,search", target).CombinedOutput(); err != nil {
				t.Fatalf("set fixture ACL: %v\n%s", err, output)
			}
			q, err := Open(path, t.TempDir(), RealClock{})
			if err != nil {
				t.Fatal(err)
			}
			defer q.Close()
			output, err := exec.Command("/bin/ls", "-lde", target).CombinedOutput()
			if err != nil {
				t.Fatalf("inspect fixture ACL: %v\n%s", err, output)
			}
			if strings.Contains(strings.TrimSpace(string(output)), "\n") {
				t.Fatalf("startup left an ACL on the target: %s", output)
			}
		})
	}
}
