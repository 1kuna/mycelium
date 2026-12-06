package jobfiles

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
)

// Mirror is a single delivery attempt selected by the queue. Its receipt
// contains the original destination and execution fence. The queue claims
// delivery durably before calling Publish, then rechecks the fence when it
// commits the acknowledgement.
type Mirror struct {
	Path, Stage  string
	ReceiptName  string
	Receipt      []byte
	Files        Manifest
	Resume       bool // Checkpoint stages retain the predecessor's offset ledger.
	Open         func(context.Context, Ref) (*os.File, error)
	SyncDir      func(*os.Root, string) error
	Progress     func()
	ObserveWrite func(Ref, int64) func(int64)
}

func (m Mirror) Publish(ctx context.Context, root *os.Root) error {
	if !relativeName(m.Path) || !relativeName(m.Stage) || m.Path == m.Stage ||
		filepath.Dir(m.Path) != filepath.Dir(m.Stage) {
		return errors.New("delivery stage must be beside its destination")
	}
	if _, err := ValidateManifest(m.Files); err != nil {
		return err
	}
	if m.ReceiptName != "" && (!relativeName(m.ReceiptName) || filepath.Base(m.ReceiptName) != m.ReceiptName) {
		return errors.New("delivery receipt must be a single file")
	}
	for name := range m.Files {
		first, _, _ := strings.Cut(name, "/")
		if strings.EqualFold(first, m.ReceiptName) || strings.EqualFold(first, ".myce-offsets") {
			return errors.New("delivery name collides with its receipt or offsets")
		}
	}
	if err := makeDirectories(root, filepath.Dir(m.Path)); err != nil {
		return err
	}
	if info, err := root.Lstat(m.Path); err == nil {
		if !info.IsDir() {
			return errors.New("delivery destination is not a real directory")
		}
		if err := m.verify(ctx, root, m.Path); err == nil {
			return m.syncParents(root)
		} else if m.ReceiptName != "" || !emptyDirectory(root, m.Path) {
			return err
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if err := makeDirectories(root, m.Stage); err != nil {
		return err
	}
	offsets := filepath.Join(m.Stage, ".myce-offsets")
	if m.Resume {
		if err := makeDirectories(root, offsets); err != nil {
			return err
		}
	}
	if m.Progress != nil {
		ctx = WithCopyProgress(ctx, m.Progress)
	}
	dirs := map[string]bool{m.Stage: true}
	for _, name := range slices.Sorted(maps.Keys(m.Files)) {
		ref := m.Files[name]
		dest := filepath.Join(m.Stage, name)
		dir := filepath.Dir(dest)
		if err := makeDirectories(root, dir); err != nil {
			return err
		}
		for p := dir; !dirs[p]; p = filepath.Dir(p) {
			dirs[p] = true
		}
		source, err := m.Open(ctx, ref)
		if err != nil {
			return &ResultTransferError{Name: name, Cause: err}
		}
		offset := ""
		if m.Resume {
			key, _ := json.Marshal(name)
			sum := sha256.Sum256(key)
			offset = filepath.Join(offsets, hex.EncodeToString(sum[:]))
		}
		if err := errors.Join(m.copy(ctx, root, source, dest, offset, ref), source.Close()); err != nil {
			return &ResultTransferError{Name: name, Cause: err}
		}
	}
	if m.ReceiptName != "" {
		if err := writeStageRecord(root, filepath.Join(m.Stage, m.ReceiptName), m.Receipt); err != nil {
			return err
		}
	}
	if err := m.checkStage(root, dirs); err != nil {
		return err
	}
	for _, dir := range slices.Backward(slices.Sorted(maps.Keys(dirs))) {
		if err := m.sync(root, dir); err != nil {
			return err
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := root.Rename(m.Stage, m.Path); err != nil {
		return err
	}
	return m.syncParents(root)
}

func (m Mirror) checkStage(root *os.Root, dirs map[string]bool) error {
	return fs.WalkDir(root.FS(), m.Stage, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if entry.IsDir() {
			if dirs[path] {
				return nil
			}
			if m.Resume && path == filepath.Join(m.Stage, ".myce-offsets") {
				return fs.SkipDir
			}
			return errors.New("unexpected delivery stage directory")
		}
		name, err := filepath.Rel(m.Stage, path)
		if err != nil {
			return err
		}
		_, expected := m.Files[name]
		if !entry.Type().IsRegular() || !expected && name != m.ReceiptName {
			return errors.New("unexpected delivery stage file")
		}
		return nil
	})
}

func (m Mirror) verify(ctx context.Context, root *os.Root, dir string) error {
	if m.ReceiptName != "" {
		existing, err := openMirrorRecord(root, filepath.Join(dir, m.ReceiptName), int64(len(m.Receipt))+1)
		if err != nil {
			return err
		}
		if !bytes.Equal(existing, m.Receipt) {
			return errors.New("conflicting delivery receipt")
		}
	}
	if m.Resume {
		return nil // A checkpoint receipt is written only after every byte has synced.
	}
	count := 0
	err := fs.WalkDir(root.FS(), dir, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if entry.IsDir() {
			return m.sync(root, path)
		}
		name, err := filepath.Rel(dir, path)
		if err != nil {
			return err
		}
		if name == m.ReceiptName {
			return nil
		}
		ref, ok := m.Files[name]
		if !ok {
			return errors.New("unexpected delivery file")
		}
		f, err := OpenRegular(root, path)
		if err != nil {
			return err
		}
		actual, err := Copy(ctx, mirrorProgress{io.Discard, m.Progress}, f, ref.SizeBytes)
		if err := errors.Join(err, f.Sync(), f.Close()); err != nil {
			return err
		}
		if ref != actual {
			return ErrIntegrity
		}
		count++
		return nil
	})
	if err == nil && count != len(m.Files) {
		err = ErrIntegrity
	}
	return err
}

type mirrorOffset struct {
	Offset int64  `json:"offset"`
	Digest []byte `json:"digest"`
}

const mirrorBlock = 64 << 20

func (m Mirror) copy(ctx context.Context, root *os.Root, src *os.File, dest, ledger string, ref Ref) (err error) {
	digest := sha256.New()
	var offset mirrorOffset
	if ledger != "" {
		data, err := openMirrorRecord(root, ledger, 512)
		if err == nil {
			if json.Unmarshal(data, &offset) != nil || offset.Offset < 0 || offset.Offset > ref.SizeBytes ||
				digest.(encoding.BinaryUnmarshaler).UnmarshalBinary(offset.Digest) != nil {
				return errors.New("invalid checkpoint mirror offset")
			}
		} else if !errors.Is(err, os.ErrNotExist) {
			return err
		}
	}
	f, err := root.OpenFile(dest, os.O_WRONLY|os.O_CREATE|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0600)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, f.Close()) }()
	st, err := f.Stat()
	if err != nil {
		return err
	}
	if !st.Mode().IsRegular() || st.Size() < offset.Offset {
		return errors.New("delivery prefix is missing")
	}
	if err := f.Truncate(offset.Offset); err != nil {
		return err
	}
	reader := contextReader{ctx, io.NewSectionReader(src, offset.Offset, ref.SizeBytes-offset.Offset)}
	var out io.Writer = io.NewOffsetWriter(f, offset.Offset)
	if m.ObserveWrite != nil {
		finish := m.ObserveWrite(ref, ref.SizeBytes-offset.Offset)
		measured := &mirrorWritten{Writer: out}
		out = measured
		defer func() { finish(measured.n) }()
	}
	dst := io.MultiWriter(mirrorProgress{out, m.Progress}, digest)
	for offset.Offset < ref.SizeBytes {
		n, err := io.CopyN(dst, reader, min(mirrorBlock, ref.SizeBytes-offset.Offset))
		if err != nil {
			return err
		}
		offset.Offset += n
		if offset.Offset == ref.SizeBytes && hex.EncodeToString(digest.Sum(nil)) != ref.SHA256 {
			return m.resetOffset(root, ledger)
		}
		if ledger != "" {
			if err := f.Sync(); err != nil {
				return err
			}
			offset.Digest, err = digest.(encoding.BinaryMarshaler).MarshalBinary()
			if err != nil {
				return err
			}
			data, _ := json.Marshal(offset)
			if err := m.writeRecord(root, ledger, data); err != nil {
				return err
			}
		}
	}
	st, err = src.Stat()
	if err != nil {
		return err
	}
	if st.Size() != ref.SizeBytes || hex.EncodeToString(digest.Sum(nil)) != ref.SHA256 {
		return m.resetOffset(root, ledger)
	}
	return f.Sync()
}

func (m Mirror) resetOffset(root *os.Root, ledger string) error {
	if ledger == "" {
		return ErrIntegrity
	}
	digest, err := sha256.New().(encoding.BinaryMarshaler).MarshalBinary()
	if err != nil {
		return errors.Join(ErrIntegrity, err)
	}
	data, _ := json.Marshal(mirrorOffset{Digest: digest})
	return errors.Join(ErrIntegrity, m.writeRecord(root, ledger, data))
}

func (m Mirror) writeRecord(root *os.Root, path string, data []byte) error {
	// Keep an interrupted temporary record for the next retry to reuse. A
	// successful rename removes the temporary name as part of publication.
	stage := path + ".tmp"
	if err := writeStageRecord(root, stage, data); err != nil {
		return err
	}
	if err := root.Rename(stage, path); err != nil {
		return err
	}
	return m.sync(root, filepath.Dir(path))
}

func writeStageRecord(root *os.Root, path string, data []byte) error {
	f, err := root.OpenFile(path, os.O_WRONLY|os.O_CREATE|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0600)
	if err != nil {
		return err
	}
	info, err := f.Stat()
	if err == nil && !info.Mode().IsRegular() {
		err = errors.New("delivery record is not a regular file")
	}
	if err == nil {
		err = f.Truncate(0)
	}
	if err != nil {
		return errors.Join(err, f.Close())
	}
	_, err = f.Write(data)
	return errors.Join(err, f.Sync(), f.Close())
}

func openMirrorRecord(root *os.Root, name string, limit int64) ([]byte, error) {
	f, err := OpenRegular(root, name)
	if err != nil {
		return nil, err
	}
	data, err := io.ReadAll(io.LimitReader(f, limit))
	return data, errors.Join(err, f.Close())
}

func (m Mirror) sync(root *os.Root, path string) error {
	if m.Progress != nil {
		defer m.Progress()
	}
	if m.SyncDir != nil {
		return m.SyncDir(root, path)
	}
	return syncDir(root, path)
}

func (m Mirror) syncParents(root *os.Root) error {
	for p := filepath.Dir(m.Path); ; p = filepath.Dir(p) {
		if err := m.sync(root, p); err != nil {
			return err
		}
		if p == "." {
			return nil
		}
	}
}

func makeDirectories(root *os.Root, path string) error {
	current := "."
	if path == "." {
		return nil
	}
	for _, part := range strings.Split(path, string(filepath.Separator)) {
		current = filepath.Join(current, part)
		if err := root.Mkdir(current, 0700); err == nil {
			continue
		} else if !errors.Is(err, os.ErrExist) {
			return err
		}
		info, err := root.Lstat(current)
		if err != nil {
			return err
		}
		if !info.IsDir() {
			return errors.New("delivery parent is not a real directory")
		}
	}
	return nil
}

func emptyDirectory(root *os.Root, path string) bool {
	f, err := root.Open(path)
	if err != nil {
		return false
	}
	_, err = f.Readdirnames(1)
	closeErr := f.Close()
	return err == io.EOF && closeErr == nil
}

type mirrorProgress struct {
	io.Writer
	progress func()
}

func (w mirrorProgress) Write(p []byte) (int, error) {
	n, err := w.Writer.Write(p)
	if n != 0 && w.progress != nil {
		w.progress()
	}
	return n, err
}

type mirrorWritten struct {
	io.Writer
	n int64
}

func (w *mirrorWritten) Write(p []byte) (int, error) {
	n, err := w.Writer.Write(p)
	w.n += int64(n)
	return n, err
}
