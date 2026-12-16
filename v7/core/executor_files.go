package core

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"math"
	"strconv"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/internal/command"
	"mycelium/v7/internal/paged"
	"mycelium/v7/store"
)

const removedGeneration = math.MaxUint64

const (
	uploadSession = 20 + iota
	wheelBinding
	fileLocation
)

type fileInput struct {
	Ref    contract.FileRef
	Offset int64
	Scope  string
}

type uploadPosition struct {
	Ref        contract.FileRef
	Generation uint64
	Offset     int64
}

func decodeFileInput(a *adminCommand, first, second, third string, body []byte) (*adminCommand, error) {
	var r fileInput
	var err error
	switch a.op {
	case command.UploadMetadata:
		ref, ok := contract.DeclaredUpload(first, second)
		if !ok {
			return nil, command.ErrFormat
		}
		r.Ref = ref
	case command.AppendUpload:
		r.Ref.SHA256 = first
		r.Offset, err = strconv.ParseInt(second, 10, 64)
		if err != nil || r.Offset < 0 || !contract.ValidSHA(first) {
			return nil, command.ErrFormat
		}
	case command.ProjectWheel:
		r.Scope = first
		r.Ref.SHA256 = second
		r.Ref.SizeBytes, err = strconv.ParseInt(third, 10, 64)
		if err != nil || !contract.ValidSHA(first) || !r.Ref.Valid() || r.Ref.SizeBytes == 0 || r.Ref.SizeBytes == math.MaxInt64 {
			return nil, command.ErrFormat
		}
	case command.RenewBlob, command.RenewResume:
		if !contract.ValidSHA(first) {
			return nil, command.ErrFormat
		}
		r.Ref.SHA256 = first
	case command.UploadProgress, command.MoveFile, command.RestoreUpload:
		r.Ref.SHA256 = hex.EncodeToString(a.event.Digest[:])
		if a.event.Ordinal > math.MaxInt64 {
			return nil, command.ErrFormat
		}
		r.Offset = int64(a.event.Ordinal)
	case command.Preflight:
		if !json.Valid(body) {
			return nil, command.ErrFormat
		}
	}
	raw, err := json.Marshal([]any{a.op, r, a.event, sha256.Sum256(body)})
	if err != nil {
		return nil, err
	}
	a.semantic = sha256.Sum256(raw)
	a.value = r
	return a, nil
}

func currentGeneration(v *paged.View, sha string) (uint64, error) {
	var generation uint64
	err := readJSON(v, fileKey(fileVersion, sha), &generation)
	if errors.Is(err, paged.ErrMissing) {
		return 0, nil
	}
	return generation, err
}

// Capture this token before checking bytes. A failed sweep changes
// the token without changing the physical generation or its location.
func reuseGeneration(v *paged.View, sha string) (uint64, error) {
	var revision uint64
	err := readJSON(v, fileKey(reuseRevision, sha), &revision)
	if errors.Is(err, paged.ErrMissing) {
		return currentGeneration(v, sha)
	}
	return revision, err
}

// The location describes exactly one incarnation. Retain a tombstone
// after removal so a delayed stat of a seed (generation zero) cannot renew it.
func replaceGeneration(b *paged.Batch, sha string, generation uint64) error {
	for _, owner := range []uint64{fileLocation, reuseRevision, fileCleanup, legacyReplacement} {
		key := fileKey(owner, sha)
		row, err := b.View().Seek(key)
		if err != nil && err != io.EOF {
			return err
		}
		if row.Key == key {
			if err := b.Delete(key); err != nil {
				return err
			}
		}
	}
	return putJSON(b, fileKey(fileVersion, sha), generation)
}

func (a *adminCommand) applyFile(t *store.PagedTx, f command.Facts) (bool, error) {
	b := t.Batch()
	v := b.View()
	if f.Callback == command.RecordStoreRefusal {
		var machine bytes.Buffer
		if err := store.CopyColumn(v, store.Machines, store.RowNumber(paged.Key{Seq: f.StoreMachine}), "id", &machine); err != nil {
			return false, err
		}
		req, err := f.RefusalRequest(a.op, machine.String())
		if err != nil {
			return false, err
		}
		miss := contract.CapacityMiss{Machine: req.First, Refusal: req.Second, Remedy: req.Third, Bytes: req.RefusedBytes, Cause: contract.CapacityDisk, At: time.Unix(0, f.Clock).UTC()}
		return true, appendPaged(t, store.CapacityMisses, miss, f.Clock)
	}
	r := a.value.(fileInput)
	sha := r.Ref.SHA256
	key := fileKey(uploadSession, sha)
	switch a.op {
	case command.ProjectWheel:
		if f.UploadedBytes != uint64(r.Ref.SizeBytes) {
			return false, command.ErrConflict
		}
		k := fileKey(wheelBinding, r.Scope+"/"+sha)
		var prior fileInput
		if err := readJSON(v, k, &prior); err == nil {
			if prior != r {
				return false, command.ErrConflict
			}
			return true, nil
		} else if !errors.Is(err, paged.ErrMissing) {
			return false, err
		}
		return true, putJSON(b, k, r)
	case command.Preflight:
		return false, command.ErrFormat // a successful check has no queue write
	case command.MoveFile:
		generation, err := currentGeneration(v, sha)
		if err != nil {
			return false, err
		}
		if generation != a.event.Revision || a.event.Success != 1 {
			return false, command.ErrConflict
		}
		var file store.File
		if ok, err := pagedRow(v, store.Files, sha, &file); err != nil || !ok {
			return false, errors.Join(err, command.ErrConflict)
		}
		if err := requireUnexpiredFile(v, sha); err != nil {
			return false, err
		}
		return true, putJSON(b, fileKey(fileLocation, sha), a.event)
	case command.RenewBlob, command.RenewResume:
		generation, err := reuseGeneration(v, sha)
		if err != nil {
			return false, err
		}
		if f.Callback != command.FileReused || generation != f.Generation || generation == removedGeneration || f.UploadedBytes > math.MaxInt64 {
			return false, command.ErrConflict
		}
		r.Ref.SizeBytes = int64(f.UploadedBytes)
		a.result = json.RawMessage("true")
	default:
		var pos uploadPosition
		err := readJSON(v, key, &pos)
		if err != nil && !errors.Is(err, paged.ErrMissing) {
			return false, err
		}
		if err == nil && pos.Ref.SHA256 != sha {
			return false, paged.ErrCorrupt
		}
		if a.op == command.UploadMetadata || a.op == command.RestoreUpload {
			if a.op == command.RestoreUpload {
				if a.event.Attempt > math.MaxInt64 || a.event.Attempt < a.event.Ordinal {
					return false, command.ErrFormat
				}
				r.Ref.SizeBytes = int64(a.event.Attempt)
			}
			if err == nil {
				if pos.Ref != r.Ref {
					return false, command.ErrConflict
				}
				a.result, _ = json.Marshal(pos)
				return true, nil
			}
			pos = uploadPosition{Ref: r.Ref, Generation: f.Sequence + 1, Offset: r.Offset}
		} else {
			if a.op == command.UploadProgress {
				if a.event.Revision != pos.Generation {
					return false, command.ErrConflict
				}
			} else if f.Generation != pos.Generation {
				return false, command.ErrConflict
			}
			if err != nil || pos.Offset != r.Offset || f.UploadedBytes > uint64(pos.Ref.SizeBytes-pos.Offset) {
				return false, command.ErrConflict
			}
			pos.Offset += int64(f.UploadedBytes)
		}
		a.result, _ = json.Marshal(pos)
		if f.Callback != command.FileStored {
			return true, putJSON(b, key, pos)
		}
		if pos.Offset != pos.Ref.SizeBytes {
			return false, command.ErrConflict
		}
		if err == nil {
			if err := b.Delete(key); err != nil {
				return false, err
			}
		}
		if err := replaceGeneration(b, sha, pos.Generation); err != nil {
			return false, err
		}
		r.Ref = pos.Ref
	}
	s := jobStep{req: a, v: v, tx: t, f: f, now: time.Unix(0, f.Clock).UTC()}
	return true, s.see(r.Ref)
}
