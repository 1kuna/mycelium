package myce

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"os"
	"sync"
)

// ReleaseSlotIdentity names saved bytes, independently of a running process.
// Version is present only after matching a verified approved artifact.
type ReleaseSlotIdentity struct {
	SHA256  string `json:"sha256"`
	Size    int64  `json:"size"`
	Version string `json:"version,omitempty"`
}

func readReleaseSlot(path string) (ReleaseSlotIdentity, error) {
	return readVerifiedReleaseSlot(path, nil)
}

func readVerifiedReleaseSlot(path string, verify func(*os.File) error) (ReleaseSlotIdentity, error) {
	st, err := os.Lstat(path)
	if err != nil || !st.Mode().IsRegular() {
		return ReleaseSlotIdentity{}, fmt.Errorf("fleet_binary_unavailable")
	}
	f, err := os.Open(path)
	if err != nil {
		return ReleaseSlotIdentity{}, err
	}
	defer f.Close()
	opened, err := f.Stat()
	if err != nil || !os.SameFile(st, opened) {
		return ReleaseSlotIdentity{}, fmt.Errorf("fleet_install_changed")
	}
	if verify != nil {
		if err := verify(f); err != nil {
			return ReleaseSlotIdentity{}, err
		}
	}
	hash := sha256.New()
	if _, err := io.Copy(hash, f); err != nil {
		return ReleaseSlotIdentity{}, err
	}
	after, err := os.Lstat(path)
	if err != nil || !os.SameFile(st, after) || st.Size() != after.Size() || !st.ModTime().Equal(after.ModTime()) {
		return ReleaseSlotIdentity{}, fmt.Errorf("fleet_install_changed")
	}
	return ReleaseSlotIdentity{SHA256: hex.EncodeToString(hash.Sum(nil)), Size: st.Size()}, nil
}

// Atomic slot publication changes file identity. Reuse a hash only while local
// identity, size and modification time agree; install preflight never uses this
// observation cache. No file I/O occurs under a queue lock.
var releaseSlotCache sync.Map

type releaseSlotObservation struct {
	info os.FileInfo
	slot ReleaseSlotIdentity
}

func observeReleaseSlot(path string) (ReleaseSlotIdentity, error) {
	info, err := os.Lstat(path)
	if err != nil {
		return ReleaseSlotIdentity{}, err
	}
	if value, ok := releaseSlotCache.Load(path); ok {
		old := value.(releaseSlotObservation)
		if os.SameFile(old.info, info) && old.info.Size() == info.Size() && old.info.ModTime().Equal(info.ModTime()) {
			return old.slot, nil
		}
	}
	slot, err := readReleaseSlot(path)
	if err == nil {
		releaseSlotCache.Store(path, releaseSlotObservation{info, slot})
	}
	return slot, err
}
