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
// can't pass for a whole one.
const piece = 64 << 10

// saved is the first of it. It repeats nothing of the job's settings.
type saved struct {
	Donor    string
	UID, GID int
	Groups   []int
	Host     string
	Seen     []string // the job's folders as it knows them
	Notes    string
}

// span is a part of a disk.
type span struct{ Off, Len int64 }

// pack leaves out free, which the disk's file system has no use for but
// still holds what was deleted there. It must be sorted.
func pack(f *os.File, about saved, free []span, to io.Writer) error {
	size, err := f.Seek(0, io.SeekEnd)
	if err != nil {
		return err
	}
	z, err := zstd.NewWriter(to, zstd.WithEncoderLevel(zstd.SpeedFastest))
	if err != nil {
		return err
	}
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
	for off := int64(0); off < size; {
		data, err := f.Seek(off, seekData)
		if errors.Is(err, syscall.ENXIO) {
			break
		}
		if err != nil {
			return err
		}
		end, err := f.Seek(data, seekHole)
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
			if string(b[:n]) == string(zero[:n]) {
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

// unpack makes the disk again, or only reads what comes before it when disk is "".
func unpack(from io.Reader, disk string) (about saved, err error) {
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
	} else if disk == "" {
		return about, nil
	}
	f, err := os.OpenFile(disk, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return about, err
	}
	defer f.Close()
	var hd [12]byte
	for {
		if _, err := io.ReadFull(z, hd[:]); err != nil {
			return about, broken(err)
		}
		off, n := int64(binary.LittleEndian.Uint64(hd[:])), binary.LittleEndian.Uint32(hd[8:])
		if n == 0 {
			return about, errors.Join(f.Truncate(off), f.Close())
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
