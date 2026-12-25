// Package launch defines the immutable metadata a worker downloads before
// a start. A description is one header followed by sorted file ranges.
// Their digests are folded at registration, so a heartbeat never needs to
// open a file dictionary.
package launch

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"math"
	"os"

	"mycelium/v7/contract"
)

var ErrInvalid = errors.New("launch: invalid or incomplete description")

const (
	Shared = iota
	Overlay
	Dependency
	Checkpoint
	RangeCount
	maxRecord = 2 << 20
)

type Range struct {
	Bytes  int64
	Digest [32]byte
}

// Add works on a name's recorded size and digest, including when the
// destination itself is too large to copy in a single transaction.
func (r *Range) Add(size int64, name [32]byte, ref contract.FileRef) error {
	raw, err := json.Marshal(ref)
	if err != nil || size < 0 || size > math.MaxInt64-12-int64(len(raw))-r.Bytes {
		return ErrInvalid
	}
	r.Bytes += 12 + size + int64(len(raw))
	h := sha256.New()
	h.Write(r.Digest[:])
	h.Write(binary.BigEndian.AppendUint64(nil, uint64(size)))
	h.Write(name[:])
	h.Write(raw)
	r.Digest = [32]byte(h.Sum(nil))
	return nil
}

type Header struct {
	Machine, Session, Ledger string
	Generation               uint64
	Launch                   contract.Launch
	Files                    [RangeCount]Range
}

func (h *Header) Encode() (contract.LaunchVersion, []byte, error) {
	raw, err := json.Marshal(h)
	if err != nil || len(raw) > maxRecord {
		return contract.LaunchVersion{}, nil, ErrInvalid
	}
	buf := binary.BigEndian.AppendUint32(nil, uint32(len(raw)))
	buf = append(buf, raw...)
	digest := sha256.Sum256(buf)
	version := contract.LaunchVersion{Ref: h.Launch.Ref, Digest: hex.EncodeToString(digest[:]), Bytes: int64(len(buf))}
	for _, files := range h.Files {
		if files.Bytes < 0 || files.Bytes > math.MaxInt64-version.Bytes {
			return contract.LaunchVersion{}, nil, ErrInvalid
		}
		version.Bytes += files.Bytes
	}
	return version, buf, nil
}

func WriteFile(w io.Writer, name string, ref contract.FileRef) error {
	raw, err := json.Marshal(ref)
	if err != nil {
		return err
	}
	prefix := binary.BigEndian.AppendUint64(nil, uint64(len(name)))
	prefix = binary.BigEndian.AppendUint32(prefix, uint32(len(raw)))
	if _, err := w.Write(prefix); err != nil {
		return err
	}
	if _, err := io.WriteString(w, name); err != nil {
		return err
	}
	_, err = w.Write(raw)
	return err
}

type cursor struct {
	input     *io.SectionReader
	name      string
	ref       contract.FileRef
	want, got Range
}

func (c *cursor) next() error {
	if c.want.Bytes == c.got.Bytes {
		if c.want != c.got {
			return ErrInvalid
		}
		c.name = ""
		return nil
	}
	var sizes [12]byte
	if _, err := io.ReadFull(c.input, sizes[:]); err != nil {
		return err
	}
	size := binary.BigEndian.Uint64(sizes[:8])
	length := binary.BigEndian.Uint32(sizes[8:])
	if size == 0 || size > maxRecord || length == 0 || length > maxRecord {
		return ErrInvalid
	}
	name := make([]byte, size)
	raw := make([]byte, length)
	if _, err := io.ReadFull(c.input, name); err != nil {
		return err
	}
	if _, err := io.ReadFull(c.input, raw); err != nil {
		return err
	}
	c.ref = contract.FileRef{}
	if err := json.Unmarshal(raw, &c.ref); err != nil || string(name) <= c.name {
		return ErrInvalid
	}
	canonical, err := json.Marshal(c.ref)
	if err != nil || !bytes.Equal(raw, canonical) {
		return ErrInvalid
	}
	c.name = string(name)
	return c.got.Add(int64(size), sha256.Sum256(name), c.ref)
}

// Inputs visits every file l stages, from its description when that is on disk.
func Inputs(l contract.Launch, visit func(string, contract.FileRef) error) error {
	if l.Pin == nil {
		for dest, ref := range l.Inputs {
			if err := visit(dest, ref); err != nil {
				return err
			}
		}
		return nil
	}
	pin, err := os.Open(l.InputFile)
	if err != nil {
		return err
	}
	defer pin.Close()
	_, err = Read(pin, *l.Pin, visit)
	return err
}

// Read verifies a pin with bounded memory. A second pass during staging
// merges the piece's overrides with the shared files and dependencies.
// Keep one record per range regardless of the number of files.
func Read(file *os.File, version contract.LaunchVersion, visit func(string, contract.FileRef) error) (Header, error) {
	var h Header
	info, err := file.Stat()
	if err != nil || !info.Mode().IsRegular() || info.Size() != version.Bytes {
		return h, ErrInvalid
	}
	var size [4]byte
	if _, err := file.ReadAt(size[:], 0); err != nil {
		return h, err
	}
	n := binary.BigEndian.Uint32(size[:])
	if n == 0 || n > maxRecord {
		return h, ErrInvalid
	}
	raw := make([]byte, n)
	if _, err := file.ReadAt(raw, 4); err != nil {
		return h, err
	}
	if err := json.Unmarshal(raw, &h); err != nil {
		return h, err
	}
	want, canonical, err := h.Encode()
	if err != nil || want != version || !bytes.Equal(raw, canonical[4:]) {
		return h, ErrInvalid
	}
	offset := int64(n) + 4
	var active [RangeCount]cursor
	for i, r := range h.Files {
		active[i] = cursor{input: io.NewSectionReader(file, offset, r.Bytes), want: r}
		offset += r.Bytes
		if err := active[i].next(); err != nil {
			return h, err
		}
	}
	// Resume paths belong to a different directory. Validate their range
	// independently and reconstruct the worker's checkpoint only at the pin.
	resume := &active[Checkpoint]
	if resume.name != "" {
		if h.Launch.Resume == nil || len(h.Launch.Resume.Files) != 0 {
			return h, ErrInvalid
		}
		h.Launch.Resume.Files = contract.FileManifest{}
		for resume.name != "" {
			h.Launch.Resume.Files[resume.name] = resume.ref
			if err := resume.next(); err != nil {
				return h, err
			}
		}
	}
	for {
		var selected *cursor
		for i := range active[:Checkpoint] {
			c := &active[i]
			if c.name != "" && (selected == nil || c.name <= selected.name) {
				selected = c
			}
		}
		if selected == nil {
			return h, nil
		}
		name := selected.name
		if visit != nil {
			if err := visit(name, selected.ref); err != nil {
				return h, err
			}
		}
		for i := range active[:Checkpoint] {
			if active[i].name == name {
				if err := active[i].next(); err != nil {
					return h, err
				}
			}
		}
	}
}
