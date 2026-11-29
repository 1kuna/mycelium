package myce

import (
	"context"
	"crypto/sha256"
	"encoding"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strconv"
)

// Persist a byte offset after syncing each 64 MiB of writes. Recovery may
// resend at most the unsynced block without issuing a sync for each network write.
const checkpointMirrorBlock = 64 << 20

type checkpointMirrorOffset struct {
	Offset int64  `json:"offset"`
	Digest []byte `json:"digest"`
}

func fileGenerationMirrorPath(prefix, id string, attempt int) string {
	return filepath.Join(prefix, id, strconv.Itoa(attempt))
}

func publishFileGenerationMirror(j Job, store *FileStore, path string, progress func()) error {
	if store == nil || j.Delivery == nil || deliveryDigest(j) != j.Delivery.ManifestSHA256 {
		return ErrStale
	}
	root, err := os.OpenRoot(path)
	if err != nil {
		return err
	}
	defer root.Close()
	if err = checkDeliveryDestination(root, path, j.Delivery.DestinationID); err != nil {
		return err
	}
	prefix, ok := j.Spec.Outputs[generationMarker]
	if !ok || !safeRelative(prefix) {
		return ErrStale
	}
	dest := fileGenerationMirrorPath(prefix, j.ID, j.Attempt)
	parent := filepath.Dir(dest)
	receipt := deliveryReceipt{
		DestinationID: j.Delivery.DestinationID, Execution: j.Delivery.Execution,
		Machine: j.Machine, Session: j.Session, Policy: localFilesProtocol,
		ManifestSHA256: j.Delivery.ManifestSHA256, Files: j.OutputRefs,
	}
	data, err := json.Marshal(receipt)
	if err != nil {
		return err
	}
	if _, err = root.Lstat(dest); err == nil {
		// Rename publishes only fully synced, stream-verified bytes. Replay its
		// receipt and the directory barrier after a lost queue acknowledgement.
		actual, err := readGenerationRecord(root, filepath.Join(dest, deliveryReceiptName), int64(len(data)))
		if err != nil {
			return err
		}
		var prior deliveryReceipt
		if json.Unmarshal(actual, &prior) != nil || identityHash(prior) != identityHash(receipt) {
			return errors.New("conflicting checkpoint mirror receipt")
		}
		return syncDeliveryAncestors(root, parent, progress)
	} else if !os.IsNotExist(err) {
		return err
	}
	stage := filepath.Join(parent, ".delivery-"+strconv.Itoa(j.Attempt))
	offsets := filepath.Join(stage, ".myce-offsets")
	if err := root.MkdirAll(offsets, 0700); err != nil {
		return err
	}
	progress()
	dirs := map[string]bool{offsets: true, stage: true}
	for _, name := range slices.Sorted(maps.Keys(j.OutputRefs)) {
		ref := j.OutputRefs[name]
		destFile := filepath.Join(stage, name)
		dir := filepath.Dir(destFile)
		if err = root.MkdirAll(dir, 0700); err != nil {
			return err
		}
		for p := dir; !dirs[p]; p = filepath.Dir(p) {
			dirs[p] = true
		}
		store.restoreMissing(ref.SHA256)
		source, err := os.Open(store.blob(ref))
		if err != nil {
			return err
		}
		offset := filepath.Join(offsets, identityHash(name))
		err = errors.Join(copyFileGenerationMirror(root, destFile, offset, source, ref, checkpointMirrorBlock, progress), source.Close())
		if err != nil {
			return err
		}
	}
	if err = writeCheckpointMirrorRecord(root, filepath.Join(stage, deliveryReceiptName), data, progress); err != nil {
		return err
	}
	for _, dir := range slices.Backward(slices.Sorted(maps.Keys(dirs))) {
		if err = syncDeliveryDirectory(root, dir, progress); err != nil {
			return err
		}
	}
	if err = renameStorageDirectory(context.Background(), filepath.Join(root.Name(), stage), func() error {
		return root.Rename(stage, dest)
	}); err != nil {
		return err
	}
	return syncDeliveryAncestors(root, parent, progress)
}

func copyFileGenerationMirror(root *os.Root, dest, offsetPath string, source io.ReadSeeker, ref FileRef, block int64, progress func()) (err error) {
	// Large checkpoint bytes flow only into the share. The saved SHA state
	// authenticates previously written bytes without reading them back.
	digest := sha256.New()
	var offset checkpointMirrorOffset
	data, err := readGenerationRecord(root, offsetPath, 512)
	if err == nil {
		if json.Unmarshal(data, &offset) != nil || offset.Offset < 0 || offset.Offset > ref.SizeBytes ||
			digest.(encoding.BinaryUnmarshaler).UnmarshalBinary(offset.Digest) != nil {
			return errors.New("invalid checkpoint mirror offset")
		}
	} else if !os.IsNotExist(err) {
		return err
	}

	f, err := root.OpenFile(dest, os.O_WRONLY|os.O_CREATE, 0600)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, f.Close()) }()
	st, err := f.Stat()
	if err != nil {
		return err
	}
	if !st.Mode().IsRegular() || st.Size() < offset.Offset {
		return errors.New("checkpoint mirror prefix is missing")
	}
	if st.Size() > offset.Offset {
		if err = f.Truncate(offset.Offset); err != nil {
			return err
		}
	}
	if _, err = f.Seek(offset.Offset, io.SeekStart); err != nil {
		return err
	}
	if _, err = source.Seek(offset.Offset, io.SeekStart); err != nil {
		return err
	}
	writer := io.MultiWriter(deliveryProgressWriter{f, progress}, digest)
	for offset.Offset < ref.SizeBytes {
		n, err := io.CopyN(writer, source, min(block, ref.SizeBytes-offset.Offset))
		if err != nil {
			return err
		}
		offset.Offset += n
		if offset.Offset == ref.SizeBytes && hex.EncodeToString(digest.Sum(nil)) != ref.SHA256 {
			// A corrupted source may have contributed a prior verified-length
			// block. Discard only this stage file's offset; the source is retained.
			removeErr := root.Remove(offsetPath)
			if os.IsNotExist(removeErr) {
				removeErr = nil
			}
			return errors.Join(errors.New("checkpoint mirror source checksum mismatch"), removeErr)
		}
		if err = f.Sync(); err != nil {
			return err
		}
		offset.Digest, err = digest.(encoding.BinaryMarshaler).MarshalBinary()
		if err != nil {
			return err
		}
		data, err := json.Marshal(offset)
		if err != nil {
			return err
		}
		if err = writeCheckpointMirrorRecord(root, offsetPath, data, progress); err != nil {
			return err
		}
		if err = syncDeliveryDirectory(root, filepath.Dir(offsetPath), progress); err != nil {
			return err
		}
	}
	if hex.EncodeToString(digest.Sum(nil)) != ref.SHA256 {
		return errors.New("checkpoint mirror source checksum mismatch")
	}
	return f.Sync()
}

func writeCheckpointMirrorRecord(root *os.Root, path string, data []byte, progress func()) error {
	tmp := path + ".tmp"
	if err := root.Remove(tmp); err != nil && !os.IsNotExist(err) {
		return err
	}
	f, err := root.OpenFile(tmp, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	_, err = f.Write(data)
	progress()
	if err = errors.Join(err, f.Sync(), f.Close()); err != nil {
		return err
	}
	return root.Rename(tmp, path)
}
