package bytestore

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

// Mirror is one delivery of verified files to a destination folder, chosen
// and fenced by the queue. Files arrive in Stage beside Path with a receipt
// naming the destination and execution, then Stage is renamed to Path.
type Mirror struct {
	Path, Stage string
	ReceiptName string
	Receipt     []byte
	Files       Manifest
	Resume      bool // Checkpoint stages keep a per-file offset ledger.
	Open        func(context.Context, Ref) (*os.File, error)
	SyncDir     func(*os.Root, string) error
	Progress    func()
}

const (
	offsetsDir  = ".myce-offsets"
	mirrorBlock = 64 << 20
)

func (m Mirror) Publish(ctx context.Context, root *os.Root) error {
	if !validName(m.Path) || !validName(m.Stage) || m.Path == m.Stage || filepath.Dir(m.Path) != filepath.Dir(m.Stage) {
		return errors.New("delivery stage must be beside its destination")
	}
	if err := m.Files.Validate(); err != nil {
		return err
	}
	if m.ReceiptName != "" && (!validName(m.ReceiptName) || filepath.Base(m.ReceiptName) != m.ReceiptName) {
		return errors.New("delivery receipt must be a single file")
	}
	for name := range m.Files {
		first, _, _ := strings.Cut(name, "/")
		if strings.EqualFold(first, m.ReceiptName) || strings.EqualFold(first, offsetsDir) {
			return errors.New("delivery name collides with its receipt or offsets")
		}
	}
	if err := mkdirs(root, filepath.Dir(m.Path)); err != nil {
		return err
	}
	if info, err := root.Lstat(m.Path); err == nil {
		if !info.IsDir() {
			return errors.New("delivery destination is not a real directory")
		}
		if err := m.verify(ctx, root); err == nil {
			return syncParents(root, filepath.Dir(m.Path), m.sync)
		} else if m.ReceiptName != "" || !emptyDir(root, m.Path) {
			return err
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if err := mkdirs(root, m.Stage); err != nil {
		return err
	}
	if m.Resume {
		if err := mkdirs(root, filepath.Join(m.Stage, offsetsDir)); err != nil {
			return err
		}
	}
	if m.Progress != nil {
		ctx = WithProgress(ctx, m.Progress)
	}
	dirs := map[string]bool{m.Stage: true}
	for _, name := range slices.Sorted(maps.Keys(m.Files)) {
		dest := filepath.Join(m.Stage, name)
		if err := mkdirs(root, filepath.Dir(dest)); err != nil {
			return err
		}
		for dir := filepath.Dir(dest); !dirs[dir]; dir = filepath.Dir(dir) {
			dirs[dir] = true
		}
		if err := m.copy(ctx, root, name, dest); err != nil {
			return &ResultTransferError{Name: name, Cause: err}
		}
	}
	if m.ReceiptName != "" {
		if err := writeInPlace(root, filepath.Join(m.Stage, m.ReceiptName), m.Receipt); err != nil {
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
	return syncParents(root, filepath.Dir(m.Path), m.sync)
}

// checkStage refuses anything in the stage this delivery did not write.
func (m Mirror) checkStage(root *os.Root, dirs map[string]bool) error {
	return fs.WalkDir(root.FS(), m.Stage, func(name string, entry fs.DirEntry, err error) error {
		switch {
		case err != nil:
			return err
		case entry.IsDir() && dirs[name]:
			return nil
		case entry.IsDir() && m.Resume && name == filepath.Join(m.Stage, offsetsDir):
			return fs.SkipDir
		case entry.IsDir():
			return errors.New("unexpected delivery stage directory")
		}
		rel := strings.TrimPrefix(name, m.Stage+"/")
		if _, ok := m.Files[rel]; !entry.Type().IsRegular() || !ok && rel != m.ReceiptName {
			return errors.New("unexpected delivery stage file")
		}
		return nil
	})
}

// verify accepts a destination already delivered: the same receipt and,
// without a resumable ledger, exactly the expected bytes.
func (m Mirror) verify(ctx context.Context, root *os.Root) error {
	if m.ReceiptName != "" {
		existing, err := readRecord(root, filepath.Join(m.Path, m.ReceiptName), int64(len(m.Receipt))+1)
		if err != nil {
			return err
		}
		if !bytes.Equal(existing, m.Receipt) {
			return errors.New("conflicting delivery receipt")
		}
	}
	if m.Resume {
		return nil // A checkpoint receipt is written only after every byte synced.
	}
	count := 0
	err := fs.WalkDir(root.FS(), m.Path, func(name string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if entry.IsDir() {
			return m.sync(root, name)
		}
		rel := strings.TrimPrefix(name, m.Path+"/")
		if rel == m.ReceiptName {
			return nil
		}
		ref, ok := m.Files[rel]
		if !ok {
			return errors.New("unexpected delivery file")
		}
		f, err := OpenRegular(root, name)
		if err != nil {
			return err
		}
		err = errors.Join(copyExact(ctx, progressWriter{io.Discard, m.Progress}, f, ref), f.Sync(), f.Close())
		count++
		return err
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

// copy writes one file into the stage. A resumable delivery records its
// synced offset and running digest after each block.
func (m Mirror) copy(ctx context.Context, root *os.Root, name, dest string) (err error) {
	ref := m.Files[name]
	src, err := m.Open(ctx, ref)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, src.Close()) }()
	ledger := ""
	if m.Resume {
		key, _ := json.Marshal(name)
		sum := sha256.Sum256(key)
		ledger = filepath.Join(m.Stage, offsetsDir, hex.EncodeToString(sum[:]))
	}
	digest := sha256.New()
	var at mirrorOffset
	if ledger != "" {
		data, err := readRecord(root, ledger, 512)
		if err == nil && (json.Unmarshal(data, &at) != nil || at.Offset < 0 || at.Offset > ref.SizeBytes ||
			digest.(encoding.BinaryUnmarshaler).UnmarshalBinary(at.Digest) != nil) {
			return errors.New("invalid checkpoint mirror offset")
		} else if err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
	}
	f, err := root.OpenFile(dest, os.O_WRONLY|os.O_CREATE|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0600)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, f.Close()) }()
	if st, err := f.Stat(); err != nil || !st.Mode().IsRegular() || st.Size() < at.Offset {
		return errors.Join(errors.New("delivery prefix is missing"), err)
	}
	if err := f.Truncate(at.Offset); err != nil {
		return err
	}
	in := reader{ctx, io.NewSectionReader(src, at.Offset, ref.SizeBytes-at.Offset)}
	out := io.MultiWriter(progressWriter{io.NewOffsetWriter(f, at.Offset), m.Progress}, digest)
	for at.Offset < ref.SizeBytes {
		n, err := io.CopyN(out, in, min(mirrorBlock, ref.SizeBytes-at.Offset))
		if err != nil {
			return err
		}
		if at.Offset += n; at.Offset == ref.SizeBytes && hex.EncodeToString(digest.Sum(nil)) != ref.SHA256 {
			return m.restart(root, ledger)
		}
		if ledger == "" {
			continue
		}
		if err := f.Sync(); err != nil {
			return err
		}
		if at.Digest, err = digest.(encoding.BinaryMarshaler).MarshalBinary(); err != nil {
			return err
		}
		data, _ := json.Marshal(at)
		if err := m.writeLedger(root, ledger, data); err != nil {
			return err
		}
	}
	if st, err := src.Stat(); err != nil || st.Size() != ref.SizeBytes || hex.EncodeToString(digest.Sum(nil)) != ref.SHA256 {
		if err != nil {
			return err
		}
		return m.restart(root, ledger)
	}
	return f.Sync()
}

// restart resets a resumable file's ledger after its bytes failed to match.
func (m Mirror) restart(root *os.Root, ledger string) error {
	if ledger == "" {
		return ErrIntegrity
	}
	digest, err := sha256.New().(encoding.BinaryMarshaler).MarshalBinary()
	if err != nil {
		return errors.Join(ErrIntegrity, err)
	}
	data, _ := json.Marshal(mirrorOffset{Digest: digest})
	return errors.Join(ErrIntegrity, m.writeLedger(root, ledger, data))
}

// writeLedger keeps an interrupted temporary record for the next try; the
// rename retires it.
func (m Mirror) writeLedger(root *os.Root, name string, data []byte) error {
	if err := writeInPlace(root, name+".tmp", data); err != nil {
		return err
	}
	if err := root.Rename(name+".tmp", name); err != nil {
		return err
	}
	return m.sync(root, filepath.Dir(name))
}

// writeInPlace overwrites a regular file and syncs it.
func writeInPlace(root *os.Root, name string, data []byte) error {
	f, err := root.OpenFile(name, os.O_WRONLY|os.O_CREATE|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0600)
	if err != nil {
		return err
	}
	if st, err := f.Stat(); err != nil || !st.Mode().IsRegular() {
		return errors.Join(errors.New("delivery record is not a regular file"), err, f.Close())
	}
	err = f.Truncate(0)
	if err == nil {
		_, err = f.Write(data)
	}
	return errors.Join(err, f.Sync(), f.Close())
}

func (m Mirror) sync(root *os.Root, name string) error {
	if m.Progress != nil {
		defer m.Progress()
	}
	if m.SyncDir != nil {
		return m.SyncDir(root, name)
	}
	return syncDir(root, name)
}

func emptyDir(root *os.Root, name string) bool {
	f, err := root.Open(name)
	if err != nil {
		return false
	}
	_, err = f.Readdirnames(1)
	return errors.Join(f.Close()) == nil && err == io.EOF
}

type progressWriter struct {
	io.Writer
	progress func()
}

func (w progressWriter) Write(p []byte) (int, error) {
	n, err := w.Writer.Write(p)
	if n != 0 && w.progress != nil {
		w.progress()
	}
	return n, err
}
