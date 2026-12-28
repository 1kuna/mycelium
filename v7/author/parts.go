package author

import (
	"archive/tar"
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"hash"
	"io"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"mycelium/v7/contract"
)

// A source travels as several tars of about partSize, cut between files. Where
// to cut depends only on the names and sizes of nearby files, so after an edit
// every other part has the bytes it had, and nobody sends or stores it again.
// A file of partSize or more travels alone, and no other part exceeds maxPart.
const (
	partSize = 4 << 20
	maxPart  = 8 << 20
	minPart  = 1 << 20
	tarBlock = 512

	stagedSource = "source.tar"
)

// parts writes the source to stage: source.tar.N, then source.tar. Read in
// that order they are one tar.
type parts struct {
	stage    string
	cache    string
	previous *os.File
	scratch  [32768]byte
	out      *os.File
	sum      hash.Hash
	size     int64
	full     bool     // the next file begins a part
	refs     manifest // closed parts by their Spec.Files name
}

func newParts(stage, cache string) *parts {
	p := &parts{stage: stage, cache: cache, refs: manifest{}}
	p.open()
	return p
}

func (p *parts) open() {
	p.sum, p.size, p.full = sha256.New(), 0, false
	p.out = nil
	if p.cache != "" {
		old := filepath.Join(p.cache, fmt.Sprintf("%06d", len(p.refs)))
		if info, err := os.Lstat(old); err == nil && info.Mode().IsRegular() {
			p.previous, _ = os.Open(old)
		}
	}
}

// Compare against the previous freeze as the canonical tar arrives. Even a
// single huge file takes constant memory. On the first difference, copy just
// the matching prefix into a new inode. Never change a pinned upload in place.
func (p *parts) Write(b []byte) (int, error) {
	if len(b) == 0 {
		return 0, nil
	}
	if p.previous != nil && len(b) > len(p.scratch) {
		n, err := p.Write(b[:len(p.scratch)])
		if err != nil {
			return n, err
		}
		m, err := p.Write(b[n:])
		return n + m, err
	}
	if p.previous != nil {
		check := p.scratch[:len(b)]
		if _, err := io.ReadFull(p.previous, check); err == nil && bytes.Equal(check, b) {
			p.sum.Write(b)
			p.size += int64(len(b))
			return len(b), nil
		}
	}
	if p.out == nil {
		f, err := os.OpenFile(filepath.Join(p.stage, stagedSource), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
		if err != nil {
			return 0, err
		}
		p.out = f
		if p.previous != nil {
			_, err = io.CopyN(f, io.NewSectionReader(p.previous, 0, p.size), p.size)
			p.previous.Close()
			p.previous = nil
			if err != nil {
				return 0, err
			}
		}
	}
	n, err := p.out.Write(b)
	p.sum.Write(b[:n])
	p.size += int64(n)
	return n, err
}

func (p *parts) close() (fileRef, error) {
	ref := fileRef{SHA256: hex.EncodeToString(p.sum.Sum(nil)), SizeBytes: p.size}
	if p.previous != nil {
		old := p.previous
		p.previous = nil
		defer old.Close()
		dest := filepath.Join(p.stage, stagedSource)
		if info, err := old.Stat(); err == nil && info.Size() == p.size {
			if err := os.Link(old.Name(), dest); err == nil {
				return ref, nil
			}
		}
		f, err := os.OpenFile(dest, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
		if err != nil {
			return ref, err
		}
		_, err = io.CopyN(f, io.NewSectionReader(old, 0, p.size), p.size)
		return ref, errors.Join(err, f.Sync(), f.Close())
	}
	if p.out == nil {
		return ref, errors.New("empty source part")
	}
	return ref, errors.Join(p.out.Sync(), p.out.Close())
}

func (p *parts) cut() error {
	ref, err := p.close()
	if err != nil {
		return err
	}
	suffix := fmt.Sprintf(".%06d", len(p.refs))
	p.refs[contract.SourceBundle+suffix] = ref
	at := filepath.Join(p.stage, stagedSource)
	err = os.Rename(at, at+suffix)
	p.open()
	return err
}

// next makes room for a file before its header is written.
func (p *parts) next(tw *tar.Writer, name string, size int64) error {
	if err := tw.Flush(); err != nil { // the padding belongs to the file before
		return err
	}
	if p.full || p.size > 0 && (size >= partSize || p.size+size+tarBlock > maxPart) {
		if err := p.cut(); err != nil {
			return err
		}
	}
	// The chance to cut after a file grows with its size, which makes parts
	// about partSize whatever the files are.
	sum := sha256.Sum256([]byte(name))
	chance := min(1, float64(size+tarBlock)/partSize)
	p.full = p.size+size >= minPart && float64(binary.BigEndian.Uint64(sum[:])) <= chance*math.MaxUint64
	return nil
}

// finish ends the tar. After parts comes an archive that only names them, so
// its digest changes with any file while no file is sent again with it.
func (p *parts) finish(tw *tar.Writer) (fileRef, error) {
	var err error
	if len(p.refs) > 0 {
		if err = tw.Flush(); err == nil {
			err = p.cut()

		}
		err = errors.Join(err, tw.WriteHeader(&tar.Header{Typeflag: tar.TypeXGlobalHeader,
			PAXRecords: map[string]string{"MYCE.parts": digest(p.refs)}}))
	}
	err = errors.Join(err, tw.Close())
	ref, cerr := p.close()
	return ref, errors.Join(err, cerr)
}

// openSource reads the staged source as the one tar its parts make up. files
// names every part, so a missing one is an error and never goes unread.
func openSource(stage string, files manifest) (*io.SectionReader, func(), error) {
	var names []string
	for name := range files {
		if contract.SourcePart(name) && name != contract.SourceBundle {
			names = append(names, name)
		}
	}
	slices.Sort(names)
	var s joined
	var size int64
	done := func() {
		for _, part := range s {
			part.f.Close()
		}
	}
	for _, name := range append(names, contract.SourceBundle) {
		f, err := os.Open(filepath.Join(stage, stagedSource+strings.TrimPrefix(name, contract.SourceBundle)))
		if err != nil {
			done()
			return nil, nil, err
		}
		s = append(s, joinedFile{f, size})
		info, err := f.Stat()
		if err != nil {
			done()
			return nil, nil, err
		}
		if info.Size() != files[name].SizeBytes {
			done()
			return nil, nil, errors.New("the frozen source changed on disk")
		}
		size += info.Size()
	}
	return io.NewSectionReader(s, 0, size), done, nil
}

type joinedFile struct {
	f     *os.File
	start int64
}

type joined []joinedFile

func (s joined) ReadAt(b []byte, off int64) (n int, err error) {
	for i, part := range s {
		if i+1 < len(s) && off >= s[i+1].start {
			continue
		}
		m, err := part.f.ReadAt(b[n:], off-part.start)
		n, off = n+m, off+int64(m)
		if err != io.EOF || n == len(b) {
			if n == len(b) {
				err = nil
			}
			return n, err
		}
	}
	return n, io.EOF
}
