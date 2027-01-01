package author

import (
	"archive/tar"
	"bytes"
	"context"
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
	"strconv"
	"strings"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/localfs"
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

// A warm cache can serve readers while its writer lock is held. Give the
// first publisher up to one second when there is no snapshot yet.
func (pl *plan) lockSource(ctx context.Context, stage string) (string, func()) {
	common, err := git(ctx, pl.root, "rev-parse", "--path-format=absolute", "--git-common-dir").Output()
	parent := strings.TrimSuffix(string(common), "\n")
	if err != nil || !filepath.IsAbs(parent) {
		return "", nil
	}
	probe := filepath.Join(stage, "clone-probe")
	if localfs.Clone(filepath.Join(parent, "HEAD"), probe) != nil {
		return "", nil
	}
	os.Remove(probe)
	cache := filepath.Join(parent, "myce-source")
	if info, err := os.Lstat(cache); err == nil && !info.IsDir() {
		return "", nil
	}
	timeout := time.Second
	if _, err := os.Lstat(filepath.Join(cache, "000000")); err == nil {
		timeout = 0
	}
	wait, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	release, _ := lockCheckout(wait, filepath.Join(parent, "myce-source.lock"), pl.Deadline, pl.Name, "")
	return cache, release
}

// Publish each changed part atomically. Readers compare every part against
// the canonical tar, so they can use parts from different freezes.
func rememberSource(stage, cache string, count int, changed []int) {
	if len(changed) == 0 || os.MkdirAll(cache, 0700) != nil {
		return
	}
	tmp := filepath.Join(stage, "cache-part")
	defer os.Remove(tmp)
	for _, i := range changed {
		slot := fmt.Sprintf("%06d", i)
		file := stagedSource
		if i < count-1 {
			file += "." + slot
		}
		if localfs.Clone(filepath.Join(stage, file), tmp) != nil || os.Rename(tmp, filepath.Join(cache, slot)) != nil {
			_ = os.RemoveAll(cache)
			return
		}
	}
	entries, _ := os.ReadDir(cache)
	for _, entry := range entries {
		if i, err := strconv.Atoi(entry.Name()); err == nil && i >= count {
			_ = os.Remove(filepath.Join(cache, entry.Name()))
		}
	}
}

// parts writes the source to stage: source.tar.N, then source.tar. Read in
// that order they are one tar.
type parts struct {
	stage    string
	cache    string
	matching bool
	dirty    bool
	changed  []int
	scratch  [32768]byte
	out      *os.File
	sum      hash.Hash
	size     int64
	full     bool                  // the next file begins a part
	refs     contract.FileManifest // closed parts by their Spec.Files name
}

func newParts(stage, cache string) (*parts, error) {
	p := &parts{stage: stage, cache: cache, refs: contract.FileManifest{}}
	return p, p.open()
}

// Clone before comparing. Only the private inode is ever read, checked or
// uploaded. A cache edit, even during comparison, cannot change those bytes.
func (p *parts) open() error {
	p.sum, p.size, p.full = sha256.New(), 0, false
	at := filepath.Join(p.stage, stagedSource)
	p.matching, p.dirty = false, true
	if p.cache != "" {
		old := filepath.Join(p.cache, fmt.Sprintf("%06d", len(p.refs)))
		if info, err := os.Lstat(old); err == nil && info.Mode().IsRegular() && localfs.Clone(old, at) == nil {
			if info, err := os.Lstat(at); err != nil || !info.Mode().IsRegular() {
				return errors.New("invalid source clone")
			}
			if f, err := os.OpenFile(at, os.O_RDWR, 0); err == nil {
				p.out, p.matching, p.dirty = f, true, false
				return nil
			}
			// A clone can inherit read-only permissions. Discard only the
			// private clone, leaving the shared snapshot untouched.
			if err := os.Remove(at); err != nil {
				return err
			}
		}
	}
	var err error
	p.out, err = os.OpenFile(at, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0600)
	return err
}

// Compare the canonical tar in bounded chunks, even for a single huge file.
// Write only mismatched ranges. A truncated or stale clone is just a miss.
func (p *parts) Write(b []byte) (int, error) {
	total := 0
	for len(b) > 0 {
		chunk := b[:min(len(b), len(p.scratch))]
		check := p.scratch[:len(chunk)]
		if !p.matching || !p.matches(check, chunk) {
			p.dirty = true
			if _, err := p.out.WriteAt(chunk, p.size); err != nil {
				return total, err
			}
		}
		p.sum.Write(chunk)
		p.size += int64(len(chunk))
		total += len(chunk)
		b = b[len(chunk):]
	}
	return total, nil
}

func (p *parts) matches(check, chunk []byte) bool {
	_, err := p.out.ReadAt(check, p.size)
	return err == nil && bytes.Equal(check, chunk)
}

func (p *parts) close() (contract.FileRef, error) {
	ref := contract.FileRef{SHA256: hex.EncodeToString(p.sum.Sum(nil)), SizeBytes: p.size}
	if p.out == nil {
		return ref, errors.New("missing source part")
	}
	var err error
	if info, e := p.out.Stat(); e != nil {
		err = e
	} else if info.Size() != p.size {
		p.dirty = true
		err = p.out.Truncate(p.size)
	}
	if p.dirty {
		p.changed = append(p.changed, len(p.refs))
	}
	return ref, errors.Join(err, p.out.Sync(), p.out.Close())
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
func (p *parts) finish(tw *tar.Writer) (contract.FileRef, error) {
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

// FrozenSource opens the exact staged tar, including all its parts.
func FrozenSource(sub contract.Submission) (io.Reader, func(), error) {
	return openSource(filepath.Dir(sub.Source), sub.Spec.Files)
}

// openSource reads the staged source as the one tar its parts make up. files
// names every part, so a missing one is an error and never goes unread.
func openSource(stage string, files contract.FileManifest) (*io.SectionReader, func(), error) {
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
