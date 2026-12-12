package store

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"mycelium/v7/contract"

	"golang.org/x/sys/unix"
)

// SQLite remembers the first opener's -shm pathname until the last WAL
// connection closes. Reuse its directory slot for a second live seed if
// it becomes available. Never overwrite another open descriptor.
func TestSeedWALDescriptorReuse(t *testing.T) {
	now := time.Unix(1000, 0)
	source := batchDB(t, filepath.Join(t.TempDir(), "source.db"), now)
	j := startJournal(t, source)
	_, a := backupSeed(t, j)
	_, b := backupSeed(t, j)
	secondDir, err := os.Open(filepath.Dir(b))
	if err != nil {
		t.Fatal(err)
	}
	defer secondDir.Close()
	first, err := OpenSeed(a)
	if err != nil {
		t.Fatal(err)
	}
	original := first.seed.dir
	fd := int(original.Fd())
	if err := j.BindReplica(seedPaths(a), replicaID()); err != nil {
		t.Fatal(err)
	}
	replicaA, _, err := OpenReplica(a, replicaID(), contract.NewFakeClock(now))
	if err != nil {
		t.Fatal(err)
	}
	defer replicaA.Close()
	if err := first.Close(); err != nil {
		t.Fatal(err)
	}
	dup, err := unix.FcntlInt(secondDir.Fd(), unix.F_DUPFD_CLOEXEC, fd)
	if err != nil {
		t.Fatal(err)
	}
	defer unix.Close(dup)
	second, err := OpenSeed(b)
	if err != nil {
		t.Fatal(err)
	}
	defer second.Close()
	before, err := os.Stat(b + "-shm")
	if err != nil {
		t.Fatal(err)
	}
	if err := replicaA.Close(); err != nil {
		t.Fatal(err)
	}
	after, err := os.Stat(b + "-shm")
	if err != nil || !os.SameFile(before, after) || dup == fd {
		t.Fatalf("replica close endangered the second WAL index: first=%d duplicate=%d: %v", fd, dup, err)
	}
	if _, err := original.Stat(); err == nil {
		t.Fatalf("last WAL close retained directory: %v", err)
	}
}

func TestCheckedOutSeedConnection(t *testing.T) {
	_, path := replicaSeed(t)
	d, err := OpenSeed(path)
	if err != nil {
		t.Fatal(err)
	}
	conn, err := d.r.Conn(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	var mode int
	if err := conn.QueryRowContext(t.Context(), "PRAGMA temp_store").Scan(&mode); err != nil || mode != 2 {
		t.Fatalf("seed temporary files can spill: %d %v", mode, err)
	}
	dir := d.seed.dir
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := dir.Stat(); err != nil {
		t.Fatalf("released directory with checked out reader: %v", err)
	}
	if err := conn.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := dir.Stat(); err == nil {
		t.Fatal("leaked directory after reader close")
	}
}
