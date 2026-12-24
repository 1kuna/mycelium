//go:build linux || darwin

package memberfs

import (
	"errors"
	"syscall"
	"testing"
)

func TestDeviceRenumbering(t *testing.T) {
	volume := [16]byte{1}
	parent := syscall.Stat_t{Dev: 12, Ino: 3}
	file := syscall.Stat_t{Dev: 12, Ino: 42}
	before, err := objectID(volume, &parent, &file, 123, 456)
	if err != nil {
		t.Fatal(err)
	}
	// Simulate remounting the entire volume under another device number.
	parent.Dev, file.Dev = 27, 27
	after, err := objectID(volume, &parent, &file, 123, 456)
	if err != nil || before != after {
		t.Fatalf("device renumbering changed durable identity: %q %q %v", before, after, err)
	}
	if other, err := objectID([16]byte{2}, &parent, &file, 123, 456); err != nil || other == before {
		t.Fatalf("different volume reused identity: %q %v", other, err)
	}
	if other, err := objectID(volume, &parent, &file, 123, 457); err != nil || other == before {
		t.Fatalf("recycled inode reused identity: %q %v", other, err)
	}
	if _, err := objectID([16]byte{}, &parent, &file, 123, 456); !errors.Is(err, ErrVolumeID) {
		t.Fatalf("accepted empty volume ID: %v", err)
	}
	if _, err := objectID(volume, &parent, &file, 0, 0); !errors.Is(err, ErrBirthTime) {
		t.Fatalf("accepted missing birth time: %v", err)
	}
	file.Dev++
	if _, err := objectID(volume, &parent, &file, 123, 456); !errors.Is(err, ErrCopy) {
		t.Fatalf("accepted another live device: %v", err)
	}
	file.Dev, file.Ino = parent.Dev, 0
	if _, err := objectID(volume, &parent, &file, 123, 456); !errors.Is(err, ErrInode) {
		t.Fatalf("accepted missing inode: %v", err)
	}
}
