package myce

import (
	"encoding/binary"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"golang.org/x/sys/unix"
)

func TestQueueStateLinuxACL(t *testing.T) {
	dir := t.TempDir()
	db := filepath.Join(dir, "queue.db")
	if err := os.WriteFile(db, nil, 0600); err != nil {
		t.Fatal(err)
	}
	if err := markStateRoots(dir); err != nil {
		t.Fatal(err)
	}

	// Linux exposes the nonzero mask as the group mode bits even though
	// neither the named user nor the owning group has any permissions.
	acl := binary.LittleEndian.AppendUint32(nil, 2) // POSIX ACL xattr version.
	for _, entry := range []struct {
		tag, perm uint16
		id        uint32
	}{
		{0x01, 7, ^uint32(0)}, // owner
		{0x02, 0, 65534},      // named user
		{0x04, 0, ^uint32(0)}, // owning group
		{0x10, 7, ^uint32(0)}, // mask
		{0x20, 0, ^uint32(0)}, // other
	} {
		acl = binary.LittleEndian.AppendUint16(acl, entry.tag)
		acl = binary.LittleEndian.AppendUint16(acl, entry.perm)
		acl = binary.LittleEndian.AppendUint32(acl, entry.id)
	}
	const access = "system.posix_acl_access"
	const inherited = "system.posix_acl_default"
	for _, path := range []string{dir, db} {
		if err := unix.Setxattr(path, access, acl, 0); errors.Is(err, unix.ENOTSUP) {
			t.Skip("fixture filesystem has no POSIX ACL support")
		} else if err != nil {
			t.Fatal(err)
		}
	}
	if err := unix.Setxattr(dir, inherited, acl, 0); err != nil {
		t.Fatal(err)
	}

	q, err := Open(db, t.TempDir(), RealClock{})
	if err != nil {
		t.Fatal(err)
	}
	defer q.Close()
	for _, check := range []struct{ path, attribute string }{
		{dir, access}, {dir, inherited}, {db, access}, {db + "-wal", access}, {db + "-shm", access},
	} {
		if _, err := unix.Getxattr(check.path, check.attribute, nil); !errors.Is(err, unix.ENODATA) {
			t.Errorf("%s on %s: want no ACL, got %v", check.attribute, check.path, err)
		}
	}
}

func TestQueueStateNonOwnedPath(t *testing.T) {
	if os.Geteuid() != 0 {
		t.Skip("chown fixture requires root")
	}
	dir := t.TempDir()
	target := filepath.Join(dir, "target")
	if err := os.Mkdir(target, 0775); err != nil {
		t.Fatal(err)
	}
	if err := os.Chown(target, 65534, -1); err != nil {
		t.Fatal(err)
	}
	db := filepath.Join(dir, "configured", "queue.db")
	if err := PrepareStateRoots(filepath.Dir(db)); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(filepath.Join(target, "actual.db"), db); err != nil {
		t.Fatal(err)
	}
	q, err := Open(db, t.TempDir(), RealClock{})
	if err == nil {
		q.Close()
		t.Fatal("queue started with a database parent owned by another user")
	}
	if !strings.Contains(err.Error(), target) || !strings.Contains(err.Error(), "uid 65534") {
		t.Fatalf("startup error must name the path and owner, got %v", err)
	}
}
