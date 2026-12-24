package follow

import (
	"bytes"
	"math/rand"
	"os"
	"testing"
	"time"
	"unsafe"

	"golang.org/x/sys/unix"
)

// Copies of a running job's disk hold only what changed since the one before,
// and together they are always the disk as it was at the last of them.
func TestCopiesAddUpToTheDisk(t *testing.T) {
	dir := t.TempDir()
	disk, err := os.Create(dir + "/disk")
	if err != nil {
		t.Fatal(err)
	}
	defer disk.Close()
	const size = 64 << 20
	r := rand.New(rand.NewSource(1))
	b := make([]byte, 1<<20)
	r.Read(b)
	if _, err := disk.WriteAt(b, 3<<20); err != nil {
		t.Fatal(err)
	}
	if err := disk.Truncate(size); err != nil {
		t.Fatal(err)
	}
	save := t.TempDir()
	c := &copies{k: &keeper{p: Plan{Save: save}}, at: dir + "/copy", about: saved{Host: "h"}}
	most, wholes := 0, 0
	for i := range 40 {
		now, err := cloneOpen(disk, c.at)
		if err != nil {
			t.Fatal(err)
		}
		want, err := os.ReadFile(disk.Name())
		if err != nil {
			t.Fatal(err)
		}
		// The disk changes on while the copy is written.
		for range r.Intn(5) {
			at := r.Int63n(size - 300<<10)
			if _, err := disk.WriteAt(b[:1+r.Intn(300<<10)], at); err != nil {
				t.Fatal(err)
			}
		}
		if r.Intn(4) == 0 {
			if err := punch(disk, r.Int63n(60)<<20, 1<<20); err != nil {
				t.Fatal(err)
			}
		}
		c.asked = time.Now()
		if err := c.write(now, nil, 0); err != nil {
			t.Fatal(err)
		}
		parts, n, err := savedProgram(save)
		if err != nil || n != int64(i+1) {
			t.Fatalf("save %d: %v, %v", n, parts, err)
		}
		p := Plan{Disk: dir + "/back"}
		if err := wake(&p, parts); err != nil {
			t.Fatal(err)
		}
		got, err := os.ReadFile(p.Disk)
		if err != nil || !bytes.Equal(got, want) {
			t.Fatalf("copy %d of %d parts is not the disk as it was (%v)", n, len(parts), err)
		}
		os.Remove(p.Disk)
		if most = max(most, len(parts)); len(parts) == 1 {
			wholes++
		}
	}
	if most < 2 || wholes < 2 {
		t.Errorf("at most %d parts, %d whole ones: both kinds should have been seen", most, wholes)
	}
	c.last.Close()
}

func punch(f *os.File, off, n int64) error {
	hole := struct {
		flags, _ uint32
		off, n   int64
	}{off: off, n: n}
	if _, _, e := unix.Syscall(unix.SYS_FCNTL, f.Fd(), 99, uintptr(unsafe.Pointer(&hole))); e != 0 { // F_PUNCHHOLE
		return e
	}
	return nil
}
