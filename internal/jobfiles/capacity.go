package jobfiles

import (
	"context"
	"errors"
	"math"
	"os"
	"path/filepath"
	"time"

	"mycelium/internal/filestore"
)

type Payload struct {
	Written, Size uint64
	Modified      time.Time
	Purpose       string
	Uploading     bool
}

type Inventory map[string]Payload

// Inventory snapshots local metadata without reading any payload bytes.
// Blobs win over uploads while the two names link to the same published bytes.
// Queue admission combines this snapshot and newer reservations under its
// short metadata turn, which remains independent of filesystem inspection.
func (s Store) Inventory(ctx context.Context) (Inventory, error) {
	root, err := os.OpenRoot(s.Dir)
	if err != nil {
		return nil, err
	}
	defer root.Close()
	result := Inventory{}
	for _, dir := range []string{"blobs", "uploads"} {
		f, err := root.Open(dir)
		if err != nil {
			return nil, err
		}
		entries, err := f.ReadDir(-1)
		if err := errors.Join(err, f.Close()); err != nil {
			return nil, err
		}
		for _, entry := range entries {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			hash := entry.Name()
			if _, seen := result[hash]; seen || (Ref{SHA256: hash}).Validate() != nil {
				continue
			}
			payload, err := inventoryEntry(root, dir, hash)
			if errors.Is(err, os.ErrNotExist) {
				continue
			}
			if err != nil {
				return nil, err
			}
			result[hash] = payload
		}
	}
	return result, nil
}

// Payload uses the same precedence as a full inventory for one digest.
func (s Store) Payload(ctx context.Context, hash string) (Payload, bool, error) {
	if err := ctx.Err(); err != nil {
		return Payload{}, false, err
	}
	if err := (Ref{SHA256: hash}).Validate(); err != nil {
		return Payload{}, false, err
	}
	root, err := os.OpenRoot(s.Dir)
	if err != nil {
		return Payload{}, false, err
	}
	defer root.Close()
	for _, dir := range []string{"blobs", "uploads"} {
		entry, err := inventoryEntry(root, dir, hash)
		if !errors.Is(err, os.ErrNotExist) {
			return entry, err == nil, err
		}
	}
	return Payload{}, false, nil
}

func inventoryEntry(root *os.Root, dir, hash string) (Payload, error) {
	path := filepath.Join(dir, hash)
	info, err := root.Lstat(path)
	if err != nil {
		return Payload{}, err
	}
	if !info.Mode().IsRegular() {
		return Payload{}, filestore.ErrIntegrity
	}
	payload := Payload{Written: uint64(info.Size()), Size: uint64(info.Size()), Modified: info.ModTime()}
	if dir != "uploads" {
		return payload, nil
	}
	payload.Uploading = true
	session, err := readUploadInfo(root, hash)
	if errors.Is(err, os.ErrNotExist) {
		if _, blobErr := root.Lstat(filepath.Join("blobs", hash)); blobErr == nil {
			return inventoryEntry(root, "blobs", hash)
		}
		return payload, nil // Unindexed bytes are charged, but never resumed.
	}
	if err != nil {
		return Payload{}, err
	}
	meta, err := root.Lstat(path + ".info")
	if errors.Is(err, os.ErrNotExist) {
		return inventoryEntry(root, "blobs", hash)
	}
	if err != nil {
		return Payload{}, err
	}
	if !meta.Mode().IsRegular() {
		return Payload{}, filestore.ErrIntegrity
	}
	if meta.ModTime().After(payload.Modified) {
		payload.Modified = meta.ModTime()
	}
	payload.Written = uint64(session.Offset)
	payload.Size = uint64(session.Size)
	payload.Purpose = session.MetaData["purpose"]
	return payload, nil
}

type SpaceUsage struct {
	Written, Allocated, Unwritten uint64
}

func (i Inventory) Usage() (usage SpaceUsage) {
	for _, payload := range i {
		usage.Written = sum(usage.Written, payload.Written)
		usage.Allocated = sum(usage.Allocated, payload.Size)
		usage.Unwritten = sum(usage.Unwritten, payload.Size-min(payload.Written, payload.Size))
	}
	return usage
}

func sum(a, b uint64) uint64 { return a + min(b, math.MaxUint64-a) }
