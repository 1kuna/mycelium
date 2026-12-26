//go:build !windows

package follow

import (
	"bufio"
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"os"
	"syscall"

	"github.com/klauspost/compress/zstd"
)

// A save is one zstd stream: what the next machine must know, then the guest's
// disk as its pieces that hold something, each with its place and length. A
// piece of length zero ends it and gives the disk's size, so a cut-short copy
// can't pass for a whole one. A save may have more such streams, each with the
// parts of the disk that changed since the one before.
const piece = 64 << 10

// saved is the first of it. It repeats nothing of the job's settings.
type saved struct {
	Donor    string
	UID, GID int
	Groups   []int
	Host     string
	Seen     []string // the job's folders as it knows them
	Notes    string
	Needs    []string `json:"-"` // contract.FileCheckpoint.Needs
}

// span is a part of a disk.
type span struct{ Off, Len int64 }

// pack leaves out free, which the disk's file system has no use for but
// still holds what was deleted there. With only, it takes no more than those
// pieces, whatever they hold. Both must be sorted.
func pack(f *os.File, about saved, free, only []span, to io.Writer) (err error) {
	size, err := f.Seek(0, io.SeekEnd)
	if err != nil {
		return err
	}
	z, err := zstd.NewWriter(to, zstd.WithEncoderLevel(zstd.SpeedFastest))
	if err != nil {
		return err
	}
	defer func() {
		if err != nil {
			// Join in-flight writes and discard buffered data without
			// finishing a stream whose disk could not be read.
			z.Reset(nil)
		}
	}()
	hdr, err := json.Marshal(about)
	if err != nil {
		return err
	}
	if _, err := z.Write(binary.LittleEndian.AppendUint32(nil, uint32(len(hdr)))); err != nil {
		return err
	}
	if _, err := z.Write(hdr); err != nil {
		return err
	}
	b, zero := make([]byte, piece), make([]byte, piece)
	var hd [12]byte
	put := func(off int64, n int) error {
		binary.LittleEndian.PutUint64(hd[:], uint64(off))
		binary.LittleEndian.PutUint32(hd[8:], uint32(n))
		_, err := z.Write(hd[:])
		return err
	}
	whole := only == nil
	next := func(off int64) (data, end int64, err error) {
		if !whole {
			if len(only) == 0 {
				return 0, 0, syscall.ENXIO
			}
			s := only[0]
			only = only[1:]
			return s.Off, min(s.Off+s.Len, size), nil
		}
		if data, err = f.Seek(off, seekData); err == nil {
			end, err = f.Seek(data, seekHole)
		}
		return
	}
	for off := int64(0); off < size; {
		data, end, err := next(off)
		if errors.Is(err, syscall.ENXIO) {
			break
		}
		if err != nil {
			return err
		}
		for off = data / piece * piece; off < end; off += piece {
			for len(free) > 0 && free[0].Off+free[0].Len <= off {
				free = free[1:]
			}
			if len(free) > 0 && free[0].Off <= off && off+piece <= free[0].Off+free[0].Len {
				continue
			}
			n, err := f.ReadAt(b, off)
			if err != nil && !errors.Is(err, io.EOF) {
				return err
			}
			if whole && string(b[:n]) == string(zero[:n]) {
				continue
			}
			if err := put(off, n); err != nil {
				return err
			}
			if _, err := z.Write(b[:n]); err != nil {
				return err
			}
		}
	}
	if err := put(size, 0); err != nil {
		return err
	}
	return z.Close()
}

// unpack puts what a stream holds on the disk.
func unpack(from io.Reader, f *os.File) (about saved, err error) {
	z, err := zstd.NewReader(bufio.NewReaderSize(from, 1<<20))
	if err != nil {
		return about, err
	}
	defer z.Close()
	b := make([]byte, piece)
	broken := func(err error) error { return badSave{errors.Join(errors.New("the saved program is incomplete"), err)} }
	if _, err := io.ReadFull(z, b[:4]); err != nil {
		return about, broken(err)
	}
	if err := json.NewDecoder(io.LimitReader(z, int64(binary.LittleEndian.Uint32(b)))).Decode(&about); err != nil {
		return about, broken(err)
	}
	var hd [12]byte
	for {
		if _, err := io.ReadFull(z, hd[:]); err != nil {
			return about, broken(err)
		}
		off, n := int64(binary.LittleEndian.Uint64(hd[:])), binary.LittleEndian.Uint32(hd[8:])
		if n == 0 {
			return about, f.Truncate(off)
		}
		if n > piece {
			return about, badSave{errors.New("the saved program is damaged")}
		}
		if _, err := io.ReadFull(z, b[:n]); err != nil {
			return about, broken(err)
		}
		if _, err := f.WriteAt(b[:n], off); err != nil {
			return about, err
		}
	}
}
