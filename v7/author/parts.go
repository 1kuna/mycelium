package author

import (
	"archive/tar"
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
	stage string
	out   *os.File
	sum   hash.Hash
	size  int64
	full  bool     // the next file begins a part
	refs  manifest // closed parts by their Spec.Files name
}

func newParts(stage string) (*parts, error) {
	p := &parts{stage: stage, refs: manifest{}}
	return p, p.open()
}

func (p *parts) open() (err error) {
	p.sum, p.size, p.full = sha256.New(), 0, false
	p.out, err = os.OpenFile(filepath.Join(p.stage, stagedSource), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	return err
}

func (p *parts) Write(b []byte) (int, error) {
	n, err := p.out.Write(b)
	p.sum.Write(b[:n])
	p.size += int64(n)
	return n, err
}

func (p *parts) close() (fileRef, error) {
	err := errors.Join(p.out.Sync(), p.out.Close())
	return fileRef{SHA256: hex.EncodeToString(p.sum.Sum(nil)), SizeBytes: p.size}, err
}

func (p *parts) cut() error {
	ref, err := p.close()
	if err != nil {
		return err
	}
	suffix := fmt.Sprintf(".%06d", len(p.refs))
	p.refs[contract.SourceBundle+suffix] = ref
	at := filepath.Join(p.stage, stagedSource)
	return errors.Join(os.Rename(at, at+suffix), p.open())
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
