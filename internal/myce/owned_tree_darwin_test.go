package myce

import (
	"errors"
	"os"
	"slices"
	"testing"
)

func TestOwnedTreeDarwinMountIdentity(t *testing.T) {
	file, err := os.Open("/")
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	root, err := cleanupAnchor(file)
	if err != nil {
		t.Fatal(err)
	}
	mounts, err := cleanupMountPoints()
	if err != nil || !slices.Contains(mounts, "/dev") {
		t.Fatalf("Darwin mount table is missing /dev: %v", err)
	}
	// Exercise the live descriptor check against devfs without invoking removal.
	if child, err := root.openChild("dev"); !errors.Is(err, errMountBoundary) {
		if err == nil {
			child.Close()
		}
		t.Fatalf("descriptor check did not refuse /dev: %v", err)
	}
}
