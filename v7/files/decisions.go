package files

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"os"
	"path/filepath"

	"mycelium/v7/contract"
	"mycelium/v7/localfs"
)

// DecisionStore holds private queue batches for the lifetime of their Raft
// entries. It has no file handler, index callbacks or retention sweep.
type DecisionStore struct {
	store *Store
}

// OpenDecisions opens the same private namespace on each member. The shared
// root must already exist. Another member can still be staging a file, so
// opening this store must not clean the temporary directory.
func OpenDecisions(root string, floor uint64) (*DecisionStore, error) {
	dir := filepath.Join(root, "decisions")
	if err := os.Mkdir(dir, 0700); err != nil && !os.IsExist(err) {
		return nil, err
	}
	if err := localfs.SyncParent(dir); err != nil {
		return nil, err
	}
	s, err := initStore(dir, floor)
	if err != nil {
		return nil, err
	}
	return &DecisionStore{store: s}, nil
}

func (d *DecisionStore) Put(ctx context.Context, batch []byte) ([sha256.Size]byte, error) {
	sum := sha256.Sum256(batch)
	ref := contract.FileRef{SHA256: hex.EncodeToString(sum[:]), SizeBytes: int64(len(batch))}
	return sum, d.store.putScoped(ctx, bytes.NewReader(batch), d.store.blobPath(ref.SHA256), ref)
}

// Read verifies the exact buffer the caller will apply, including on replay.
func (d *DecisionStore) Read(sum [sha256.Size]byte) ([]byte, error) {
	data, err := os.ReadFile(d.store.blobPath(hex.EncodeToString(sum[:])))
	if err != nil {
		return nil, err
	}
	if sha256.Sum256(data) != sum {
		return nil, ErrIntegrity
	}
	return data, nil
}
