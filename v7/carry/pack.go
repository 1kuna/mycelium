//go:build darwin || linux

package carry

import (
	"bufio"
	"encoding/binary"
	"errors"
	"io"
	"os"
	"syscall"

	"github.com/klauspost/compress/zstd"
)

// The disk travels as its non-empty pieces: offset, length, bytes. A piece of length zero
// ends it and gives the disk's size, so a cut-short copy can't pass for a whole one.
const piece = 64 << 10

func pack(disk string, to io.Writer) error {
	f, err := os.Open(disk)
	if err != nil {
		return err
	}
	defer f.Close()
	size, err := f.Seek(0, io.SeekEnd)
	if err != nil {
		return err
	}
	z, err := zstd.NewWriter(to, zstd.WithEncoderLevel(zstd.SpeedFastest))
	if err != nil {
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

func unpack(from io.Reader, disk string) error {
	z, err := zstd.NewReader(bufio.NewReaderSize(from, chunk))
	if err != nil {
		return err
	}
	defer z.Close()
	f, err := os.OpenFile(disk, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	defer f.Close()
	b := make([]byte, piece)
	var hd [12]byte
	for {
		if _, err := io.ReadFull(z, hd[:]); err != nil {
			return errors.Join(errors.New("the saved program is incomplete"), err)
		}
		off, n := int64(binary.LittleEndian.Uint64(hd[:])), binary.LittleEndian.Uint32(hd[8:])
		if n == 0 {
			return errors.Join(f.Truncate(off), f.Close())
		}
		if n > piece {
			return errors.New("the saved program is damaged")
		}
		if _, err := io.ReadFull(z, b[:n]); err != nil {
			return err
		}
		if _, err := f.WriteAt(b[:n], off); err != nil {
			return err
		}
	}
}
