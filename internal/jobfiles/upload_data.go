package jobfiles

import (
	"context"
	"crypto/sha256"
	"encoding"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"hash"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"syscall"
	"time"

	"mycelium/internal/filestore"

	tus "github.com/tus/tusd/v2/pkg/handler"
)

const digestSuffix = ".sha256"
const digestMagic = "myce upload sha256 v1\n"

var errExcessUpload = errors.New("upload exceeds declared length")

// Keep reading the predecessor's digest sidecar. Missing and torn sidecars
// only cost hashing the retained prefix. The staged bytes are authoritative.
func loadDigest(root *os.Root, path string, data *os.File) (int64, hash.Hash) {
	h := sha256.New()
	f, err := filestore.OpenRegular(root, path+digestSuffix)
	if err != nil {
		return 0, h
	}
	defer f.Close()
	before, err := data.Stat()
	if err != nil {
		return 0, h
	}
	record, err := f.Stat()
	if err != nil {
		return 0, h
	}
	lastWrite, known := uploadChangeTime(before)
	recorded, stamped := uploadChangeTime(record)
	if !known || !stamped || lastWrite.After(recorded) {
		return 0, h
	}
	b, err := io.ReadAll(io.LimitReader(f, 512))
	start := len(digestMagic)
	if err != nil || len(b) < start+8+sha256.Size || string(b[:start]) != digestMagic {
		return 0, h
	}
	serialized := b[:len(b)-sha256.Size]
	end := int64(binary.BigEndian.Uint64(serialized[start:]))
	if sha256.Sum256(serialized) != [sha256.Size]byte(b[len(serialized):]) || end < 0 {
		return 0, h
	}
	if err := h.(encoding.BinaryUnmarshaler).UnmarshalBinary(serialized[start+8:]); err != nil {
		return 0, sha256.New()
	}
	return end, h
}

func saveDigest(root *os.Root, path string, h hash.Hash, size int64) {
	encoded, err := h.(encoding.BinaryMarshaler).MarshalBinary()
	if err != nil {
		return
	}
	record := binary.BigEndian.AppendUint64([]byte(digestMagic), uint64(size))
	record = append(record, encoded...)
	checksum := sha256.Sum256(record)
	// The payload's barrier came first. This acceleration record may be lost
	// on a crash, in which case the next request hashes the retained bytes.
	if err := replaceRecord(root, path+digestSuffix, append(record, checksum[:]...), false); err != nil {
		_ = remove(root, path+digestSuffix)
	}
}

func digestThrough(ctx context.Context, root *os.Root, path string, f *os.File, size int64) (hash.Hash, error) {
	at, h := loadDigest(root, path, f)
	if at > size {
		at, h = 0, sha256.New()
	}
	source := io.NewSectionReader(f, at, size-at)
	n, err := io.Copy(h, verificationReader{contextReader{ctx, source}})
	if n != size-at && err == nil {
		err = io.ErrUnexpectedEOF
	}
	return h, err
}

func appendUpload(ctx context.Context, root *os.Root, info tus.FileInfo, body io.Reader, at time.Time, finish func(func() error) error) (_ int64, err error) {
	path := dataPath(info.ID)
	before, err := root.Lstat(path)
	if err != nil {
		return 0, err
	}
	if !before.Mode().IsRegular() || before.Size() != info.Offset {
		return 0, filestore.ErrIntegrity
	}
	f, err := root.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		return 0, err
	}
	defer func() { err = errors.Join(err, f.Close()) }()
	opened, err := f.Stat()
	if err != nil {
		return 0, err
	}
	if !os.SameFile(before, opened) || opened.Size() != info.Offset {
		return 0, filestore.ErrIntegrity
	}
	h, err := digestThrough(ctx, root, path, f, info.Offset)
	if err != nil {
		return 0, err
	}
	remaining := info.Size - info.Offset
	src := contextReader{ctx, body}
	dst := io.MultiWriter(io.NewOffsetWriter(f, info.Offset), h)
	n, readErr := io.Copy(dst, io.LimitReader(src, remaining))
	if readErr == nil && n == remaining {
		var extra [1]byte
		if _, err := io.ReadFull(src, extra[:]); err == nil {
			return info.Offset, errors.Join(errExcessUpload, f.Truncate(info.Offset), f.Sync())
		} else if err != io.EOF {
			readErr = err
		}
	}
	end := info.Offset + n
	sync := func() error {
		if err := errors.Join(root.Chtimes(path, at, at), root.Chtimes(path+".info", at, at), f.Sync()); err != nil {
			return err
		}
		// Any completed prefix can be used after an interrupted request.
		saveDigest(root, path, h, end)
		return nil
	}
	if end == info.Size && readErr == nil {
		return end, finish(sync)
	}
	return end, errors.Join(readErr, sync())
}

func publishUpload(ctx context.Context, root *os.Root, ref Ref, at time.Time, sync func(*os.Root, string) error) (bool, error) {
	path := dataPath(ref.SHA256)
	f, err := filestore.OpenRegular(root, path)
	if err != nil {
		return false, err
	}
	defer f.Close()
	h, err := digestThrough(ctx, root, path, f, ref.SizeBytes)
	if err != nil {
		return false, err
	}
	if hex.EncodeToString(h.Sum(nil)) != ref.SHA256 {
		return false, filestore.ErrIntegrity
	}
	dst := filepath.Join("blobs", ref.SHA256)
	fresh := true
	switch err := root.Link(path, dst); {
	case errors.Is(err, os.ErrExist):
		fresh = false
		existing, err := filestore.OpenRegular(root, dst)
		if err != nil {
			return false, err
		}
		actual, copyErr := filestore.Copy(ctx, io.Discard, existing, ref.SizeBytes)
		if err := errors.Join(copyErr, existing.Close()); err != nil {
			return false, err
		}
		if actual != ref {
			return false, filestore.ErrIntegrity
		}
	case err != nil:
		return false, err
	}
	return fresh, errors.Join(touch(root, dst, at), sync(root, "blobs"))
}

func clearUpload(root *os.Root, id string) error {
	path := dataPath(id)
	return errors.Join(remove(root, path), remove(root, path+".info"),
		remove(root, path+digestSuffix), syncDir(root, "uploads"))
}

// A predecessor or an interrupted writer may alter bytes without changing
// the recorded offset. The digest accelerates only a file that has not changed
// since the sidecar was written.
func uploadChangeTime(info os.FileInfo) (time.Time, bool) {
	st, ok := info.Sys().(*syscall.Stat_t)
	if !ok {
		return time.Time{}, false
	}
	v := reflect.ValueOf(st).Elem()
	t := v.FieldByName("Ctim")
	if !t.IsValid() {
		t = v.FieldByName("Ctimespec")
	}
	if !t.IsValid() {
		return time.Time{}, false
	}
	return time.Unix(t.FieldByName("Sec").Int(), t.FieldByName("Nsec").Int()), true
}

type verificationReadKey struct{}
type verificationReader struct{ contextReader }

func (r verificationReader) Read(p []byte) (int, error) {
	n, err := r.contextReader.Read(p)
	if n > 0 {
		if report, ok := r.ctx.Value(verificationReadKey{}).(func(context.Context)); ok {
			report(r.ctx)
		}
	}
	return n, err
}
