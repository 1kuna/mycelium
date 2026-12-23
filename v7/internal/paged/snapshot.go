package paged

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"io"
	"os"
	"path/filepath"
	"runtime"

	"mycelium/v7/localfs"
)

// The snapshot contains the complete logical projection, including
// configuration, fences, receipts and the event cursor. The Raft
// member's private identity, vote and hard state live outside it.
var magic = [8]byte{'M', 'Y', 'C', 'E', 'P', 'A', 'G', 'E'}

type snapshotRecord struct {
	Record
	Source Key // earlier key holding identical bytes, or zero for inline
}

// A snapshot can contain millions of tiny records and links. Budget at
// least 1 KiB per record while keeping the 4 MiB payload budget.
const snapshotBatchUnit = 1 << 10

type snapshotFile struct {
	io.Writer
	left int64
}

func (f *snapshotFile) Write(p []byte) (int, error) {
	if int64(len(p)) > f.left {
		return 0, busy("snapshot space exhausted")
	}
	n, err := f.Writer.Write(p)
	f.left -= int64(n)
	return n, err
}

// Save owns snapshot.pending and snapshot.bin in the member's checkpoint
// directory. A retry replaces only abandoned staging. Only rename the
// synced file after reading its checksum back from disk.
func (s *Store) Save(ctx context.Context, dir string) (Root, error) {
	root, err := os.OpenRoot(dir)
	if err != nil {
		return Root{}, err
	}
	defer root.Close()
	return s.SaveAt(ctx, root)
}

// SaveAt keeps publication relative to the member's pinned directory.
func (s *Store) SaveAt(ctx context.Context, dir *os.Root) (Root, error) {
	return s.SaveBound(ctx, dir, nil)
}

// SaveBound captures metadata from the exact generation being written.
// The owner can advance and publish another root during the copy.
func (s *Store) SaveBound(ctx context.Context, dir *os.Root, bind func(*View) error) (Root, error) {
	if !s.snapshot.TryLock() {
		return Root{}, busy("snapshot busy")
	}
	defer s.snapshot.Unlock()
	var result Root
	err := s.Read(ctx, func(v *View) error {
		if bind != nil {
			if err := bind(v); err != nil {
				return err
			}
		}
		const pending = "snapshot.pending"
		if err := dir.Remove(pending); err != nil && !os.IsNotExist(err) {
			return err
		}
		f, err := dir.OpenFile(pending, os.O_CREATE|os.O_EXCL|os.O_RDWR, 0600)
		if err != nil {
			return err
		}
		defer dir.Remove(pending)
		defer f.Close()
		if err := v.snapshot(&snapshotFile{Writer: f, left: s.limits.SnapshotBytes}); err != nil {
			return err
		}
		if err := f.Sync(); err != nil {
			return err
		}
		end, err := f.Seek(0, io.SeekCurrent)
		if err != nil {
			return err
		}
		if _, err := f.Seek(0, io.SeekStart); err != nil {
			return err
		}
		h := sha256.New()
		buf := make([]byte, PageSize)
		for left := end - sha256.Size; left > 0; {
			if err := v.ctx.Err(); err != nil {
				return err
			}
			p := buf[:min(left, PageSize)]
			if _, err := io.ReadFull(f, p); err != nil {
				return err
			}
			h.Write(p)
			left -= int64(len(p))
		}
		if err := trailer(f, [32]byte(h.Sum(nil))); err != nil {
			return err
		}
		if err := f.Close(); err != nil {
			return err
		}
		if err := v.ctx.Err(); err != nil {
			return err
		}
		if runtime.GOOS == "windows" {
			if err := localfs.RenameDurable(f.Name(), filepath.Join(dir.Name(), "snapshot.bin")); err != nil {
				return err
			}
			result = v.Root()
			return nil
		}
		if err := dir.Rename(pending, "snapshot.bin"); err != nil {
			return err
		}
		parent, err := dir.Open(".")
		if err != nil {
			return err
		}
		if err := errors.Join(parent.Sync(), parent.Close()); err != nil {
			return err
		}
		result = v.Root()
		return nil
	})
	return result, err
}

// WriteBackup streams a committed root through the bulk pool. Unlike a
// request, backup has no wall clock deadline. The store can still evict
// its pin to protect writer headroom.
func (s *Store) WriteBackup(ctx context.Context, write func(context.Context, Root, func(io.Writer) error) error) error {
	return s.backupPin(ctx, func(v *View) error {
		return write(v.ctx, v.Root(), func(out io.Writer) error {
			return v.snapshot(&snapshotFile{Writer: out, left: s.limits.SnapshotBytes})
		})
	})
}

func (s *Store) backupPin(ctx context.Context, fn func(*View) error) error {
	if err := s.admit(ctx, true); err != nil {
		return err
	}
	defer s.release(response, streamBytes)
	return s.pinned(ctx, s.readers, fn)
}

// SnapshotRoot reads the header only. InstallCommitted verifies the
// advertised root, payload and trailer before installing it.
func SnapshotRoot(in io.Reader) (Root, error) {
	var tag [8]byte
	var root Root
	if err := binary.Read(in, binary.BigEndian, &tag); err != nil {
		return root, err
	}
	if tag != magic {
		return root, ErrCorrupt
	}
	err := binary.Read(in, binary.BigEndian, &root)
	return root, err
}

func (v *View) snapshot(dst io.Writer) error {
	h := sha256.New()
	w := io.MultiWriter(dst, h)
	if err := binary.Write(w, binary.BigEndian, magic); err != nil {
		return err
	}
	if err := binary.Write(w, binary.BigEndian, v.Root()); err != nil {
		return err
	}
	var cursor Key
	var count, total int64
	var logical frontier
	for {
		r, obj, err := nextRecord(v.ctx, v.sql(), v.gen.id, cursor)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return err
		}
		source, err := firstKey(v.ctx, v.sql(), v.gen.id, obj)
		if err != nil {
			return err
		}
		row := snapshotRecord{Record: r, Source: source}
		if row.Source == r.Key {
			row.Source = Key{}
		}
		if err := binary.Write(w, binary.BigEndian, row); err != nil {
			return err
		}
		if row.Source == (Key{}) {
			if err := v.Copy(r.Key, w); err != nil {
				return err
			}
		}
		logical.record(r)
		if r.Size > v.gen.Bytes-total {
			return ErrCorrupt
		}
		total += r.Size
		count++
		cursor = r.Key
	}
	if count != v.gen.Count || total != v.gen.Bytes || logical.sum() != v.gen.Digest {
		return ErrCorrupt
	}
	return write(dst, h.Sum(nil))
}

func firstKey(ctx context.Context, db statements, gen, obj int64) (Key, error) {
	if gen < 0 {
		return (directory{ctx, db, gen, reverse}).first(obj)
	}
	var raw []byte
	if err := db.QueryRowContext(ctx, "SELECT k FROM facts WHERE object=? AND gen=? ORDER BY k LIMIT 1", obj, gen).Scan(&raw); err != nil {
		return Key{}, err
	}
	var key Key
	_, err := binary.Decode(raw, binary.BigEndian, &key)
	return key, err
}

func trailer(r io.Reader, sum [32]byte) error {
	var got [32]byte
	if _, err := io.ReadFull(r, got[:]); err != nil {
		return err
	}
	var extra [1]byte
	if _, err := io.ReadFull(r, extra[:]); err != io.EOF || sum != got {
		return ErrCorrupt
	}
	return nil
}

// Install stages a complete private index. A bad header, torn page,
// conflicting reference or checksum failure leaves the old root active.
func (s *Store) Install(ctx context.Context, src io.Reader) error {
	return s.install(ctx, src, nil, nil)
}

// InstallCommitted requires a boundary authenticated independently of
// the stream. The snapshot checksum alone says nothing about which
// committed prefix a valid same-cluster generation represents.
func (s *Store) InstallCommitted(ctx context.Context, src io.Reader, boundary Root) error {
	return s.install(ctx, src, &boundary, nil)
}

// InstallRaft verifies the private generation before the durable log
// boundary moves. From that point recovery must finish publication.
func (s *Store) InstallRaft(ctx context.Context, src io.Reader, boundary Root, commitLog func(*View) error) error {
	if commitLog == nil {
		return ErrBase
	}
	return s.install(ctx, src, &boundary, commitLog)
}

func (s *Store) install(ctx context.Context, src io.Reader, boundary *Root, commitLog func(*View) error) error {
	if !s.reserve(ingress, streamBytes, false) {
		return busy("ingress pool full")
	}
	defer s.release(ingress, streamBytes)
	base := s.Current()
	h := sha256.New()
	r := io.TeeReader(src, h)
	root, err := SnapshotRoot(r)
	if err != nil {
		return err
	}
	if root.Version != Format || root.Cluster != base.Cluster || boundary != nil && *boundary != root {
		return ErrBase
	}
	if root.Count < 0 || root.Bytes < 0 {
		return ErrCorrupt
	}
	decode := func(b *Batch) error {
		var previous Key
		left := root.Bytes
		var logical frontier
		for n := int64(0); n < root.Count; n++ {
			if err := ctx.Err(); err != nil {
				return err
			}
			var row snapshotRecord
			if err := binary.Read(r, binary.BigEndian, &row); err != nil {
				return err
			}
			if row.Size < 0 || row.Size > left || !previous.less(row.Key) {
				return ErrCorrupt
			}
			if row.Source == (Key{}) {
				if err := b.Put(row.Key, row.Attribute, row.Size, r); err != nil {
					return err
				}
			} else {
				if !row.Source.less(row.Key) {
					return ErrCorrupt
				}
				if err := b.reserveBatch(0); err != nil {
					return err
				}
				if err := b.Link(row.Key, row.Attribute, row.Source); err != nil {
					return err
				}
			}
			logical.record(row.Record)
			left -= row.Size
			previous = row.Key
		}
		if left != 0 || root.Digest != logical.sum() {
			return ErrCorrupt
		}
		return trailer(src, [32]byte(h.Sum(nil)))
	}
	return s.stageBeforePublish(ctx, base, root.Position, &root, false, func(b *Batch) error {
		return b.writeBatches(snapshotBatchUnit, decode)
	}, commitLog)
}

func (k Key) less(other Key) bool {
	return string(k.bytes()) < string(other.bytes())
}
