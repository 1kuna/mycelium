package bytestore

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding"
	"encoding/json"
	"errors"
	"fmt"
	"hash"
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
	if err := m.check(); err != nil {
		return err
	}
	if err := mkdirs(root, filepath.Dir(m.Path)); err != nil {
		return err
	}
	if m.Progress != nil {
		ctx = WithProgress(ctx, m.Progress)
	}
	done, err := m.delivered(ctx, root)
	if done || err != nil {
		return err
	}
	dirs, err := m.fill(ctx, root)
	if err != nil {
		return err
	}
	for _, dir := range slices.Backward(slices.Sorted(maps.Keys(dirs))) {
		if err := m.sync(root, dir); err != nil {
			return err
		}
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if err := root.Rename(m.Stage, m.Path); err != nil {
		return err
	}
	return syncUp(root, filepath.Dir(m.Path), m.sync)
}

func (m Mirror) check() error {
	switch {
	case !validName(m.Path) || !validName(m.Stage) || m.Path == m.Stage || filepath.Dir(m.Path) != filepath.Dir(m.Stage):
		return errors.New("delivery stage must be beside its destination")
	case m.ReceiptName != "" && (!validName(m.ReceiptName) || strings.Contains(m.ReceiptName, "/")):
		return errors.New("delivery receipt must be a single file")
	}
	if err := m.Files.Validate(); err != nil {
		return err
	}
	for name := range m.Files {
		top, _, _ := strings.Cut(name, "/")
		if strings.EqualFold(top, offsetsDir) || strings.EqualFold(top, m.ReceiptName) {
			return errors.New("delivery name collides with its receipt or offsets")
		}
	}
	return nil
}

// delivered reports a destination that already holds this delivery. An
// empty destination without a receipt is filled again.
func (m Mirror) delivered(ctx context.Context, root *os.Root) (bool, error) {
	info, err := root.Lstat(m.Path)
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if !info.IsDir() {
		return false, errors.New("delivery destination is not a real directory")
	}
	if err := m.matches(ctx, root); err != nil {
		if m.ReceiptName == "" && emptyDir(root, m.Path) {
			return false, nil
		}
		return false, err
	}
	return true, syncUp(root, filepath.Dir(m.Path), m.sync)
}

// matches compares a delivered folder: the same receipt and, without a
// resumable ledger, exactly the expected bytes.
func (m Mirror) matches(ctx context.Context, root *os.Root) error {
	if m.ReceiptName != "" {
		have, err := readRecord(root, filepath.Join(m.Path, m.ReceiptName), int64(len(m.Receipt))+1)
		if err != nil {
			return err
		}
		if !bytes.Equal(have, m.Receipt) {
			return errors.New("conflicting delivery receipt")
		}
	}
	if m.Resume {
		return nil // A checkpoint receipt is written only after every byte synced.
	}
	unseen := maps.Clone(m.Files)
	err := fs.WalkDir(root.FS(), m.Path, func(name string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if entry.IsDir() {
			return m.sync(root, name)
		}
		rel := strings.TrimPrefix(name, m.Path+"/")
		ref, expected := unseen[rel]
		switch {
		case rel == m.ReceiptName:
			return nil
		case !expected:
			return errors.New("unexpected delivery file")
		}
		delete(unseen, rel)
		f, err := OpenRegular(root, name)
		if err != nil {
			return err
		}
		defer f.Close()
		if err := copyExact(ctx, io.Discard, f, ref); err != nil {
			return err
		}
		return f.Sync()
	})
	if err == nil && len(unseen) > 0 {
		err = ErrIntegrity
	}
	return err
}

// fill writes every file and the receipt into the stage, refuses anything
// else found there, and returns the stage's directories.
func (m Mirror) fill(ctx context.Context, root *os.Root) (map[string]bool, error) {
	if err := mkdirs(root, m.Stage); err != nil {
		return nil, err
	}
	if m.Resume {
		if err := mkdirs(root, filepath.Join(m.Stage, offsetsDir)); err != nil {
			return nil, err
		}
	}
	dirs := map[string]bool{m.Stage: true}
	for _, name := range slices.Sorted(maps.Keys(m.Files)) {
		dest := filepath.Join(m.Stage, name)
		for dir := filepath.Dir(dest); !dirs[dir]; dir = filepath.Dir(dir) {
			dirs[dir] = true
		}
		err := mkdirs(root, filepath.Dir(dest))
		if err == nil {
			err = m.copy(ctx, root, name, dest)
		}
		if err != nil {
			return nil, &ResultTransferError{Name: name, Cause: err}
		}
	}
	if m.ReceiptName != "" {
		if err := overwrite(root, filepath.Join(m.Stage, m.ReceiptName), m.Receipt); err != nil {
			return nil, err
		}
	}
	err := fs.WalkDir(root.FS(), m.Stage, func(name string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if entry.IsDir() {
			if m.Resume && name == filepath.Join(m.Stage, offsetsDir) {
				return fs.SkipDir
			}
			if !dirs[name] {
				return errors.New("unexpected delivery stage directory")
			}
			return nil
		}
		rel := strings.TrimPrefix(name, m.Stage+"/")
		if _, ok := m.Files[rel]; !entry.Type().IsRegular() || !ok && rel != m.ReceiptName {
			return errors.New("unexpected delivery stage file")
		}
		return nil
	})
	return dirs, err
}

// ledger is a resumable file's synced offset and the hash state up to it.
type ledger struct {
	Offset int64  `json:"offset"`
	Digest []byte `json:"digest"`
}

func (m Mirror) ledgerName(name string) string {
	key, _ := json.Marshal(name)
	return filepath.Join(m.Stage, offsetsDir, fmt.Sprintf("%x", sha256.Sum256(key)))
}

// copy writes one file into the stage. A resumable delivery continues from
// its ledger and records the synced offset after each block.
func (m Mirror) copy(ctx context.Context, root *os.Root, name, dest string) error {
	ref := m.Files[name]
	src, err := m.Open(ctx, ref)
	if err != nil {
		return err
	}
	defer src.Close()
	h, at, book := sha256.New(), ledger{}, ""
	if m.Resume {
		book = m.ledgerName(name)
		switch saved, err := readRecord(root, book, 512); {
		case errors.Is(err, os.ErrNotExist):
		case err != nil:
			return err
		case json.Unmarshal(saved, &at) != nil || at.Offset < 0 || at.Offset > ref.SizeBytes ||
			h.(encoding.BinaryUnmarshaler).UnmarshalBinary(at.Digest) != nil:
			return errors.New("invalid checkpoint mirror offset")
		}
	}
	out, err := root.OpenFile(dest, os.O_WRONLY|os.O_CREATE|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0600)
	if err != nil {
		return err
	}
	defer out.Close()
	if info, err := out.Stat(); err != nil || !info.Mode().IsRegular() || info.Size() < at.Offset {
		return errors.Join(errors.New("delivery prefix is missing"), err)
	}
	if err := out.Truncate(at.Offset); err != nil {
		return err
	}
	in := reader{ctx, io.NewSectionReader(src, at.Offset, ref.SizeBytes-at.Offset)}
	sink := io.MultiWriter(io.NewOffsetWriter(out, at.Offset), h)
	for at.Offset < ref.SizeBytes {
		n, err := io.CopyN(sink, in, min(mirrorBlock, ref.SizeBytes-at.Offset))
		if err != nil {
			return err
		}
		at.Offset += n
		if at.Offset == ref.SizeBytes && sumRef(h, at.Offset) != ref {
			return m.restart(root, book)
		}
		if book != "" {
			if err := m.record(root, out, book, h, at); err != nil {
				return err
			}
		}
	}
	if info, err := src.Stat(); err != nil {
		return err
	} else if info.Size() != ref.SizeBytes || sumRef(h, at.Offset) != ref {
		return m.restart(root, book)
	}
	return out.Sync()
}

// record syncs the bytes so far, then the ledger that vouches for them.
func (m Mirror) record(root *os.Root, out *os.File, book string, h hash.Hash, at ledger) error {
	state, err := h.(encoding.BinaryMarshaler).MarshalBinary()
	if err == nil {
		err = out.Sync()
	}
	if err != nil {
		return err
	}
	at.Digest = state
	data, _ := json.Marshal(at)
	return m.saveLedger(root, book, data)
}

// restart resets a resumable file's ledger after its bytes failed to match.
func (m Mirror) restart(root *os.Root, book string) error {
	if book == "" {
		return ErrIntegrity
	}
	empty, err := sha256.New().(encoding.BinaryMarshaler).MarshalBinary()
	if err == nil {
		data, _ := json.Marshal(ledger{Digest: empty})
		err = m.saveLedger(root, book, data)
	}
	return errors.Join(ErrIntegrity, err)
}

// saveLedger writes through a fixed temporary name, which an interrupted try
// leaves for the next one to overwrite; the rename retires it.
func (m Mirror) saveLedger(root *os.Root, book string, data []byte) error {
	if err := overwrite(root, book+".tmp", data); err != nil {
		return err
	}
	if err := root.Rename(book+".tmp", book); err != nil {
		return err
	}
	return m.sync(root, filepath.Dir(book))
}

// overwrite replaces a regular file's contents in place and syncs it.
func overwrite(root *os.Root, name string, data []byte) error {
	f, err := root.OpenFile(name, os.O_WRONLY|os.O_CREATE|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0600)
	if err != nil {
		return err
	}
	defer f.Close()
	if info, err := f.Stat(); err != nil || !info.Mode().IsRegular() {
		return errors.Join(errors.New("delivery record is not a regular file"), err)
	}
	if err := f.Truncate(0); err != nil {
		return err
	}
	if _, err := f.WriteAt(data, 0); err != nil {
		return err
	}
	return f.Sync()
}

// sync syncs a directory, counting as progress.
func (m Mirror) sync(root *os.Root, name string) error {
	sync := m.SyncDir
	if sync == nil {
		sync = syncDir
	}
	err := sync(root, name)
	if m.Progress != nil {
		m.Progress()
	}
	return err
}

func emptyDir(root *os.Root, name string) bool {
	f, err := root.Open(name)
	if err != nil {
		return false
	}
	defer f.Close()
	names, err := f.Readdirnames(1)
	return err == io.EOF && len(names) == 0
}
