package standby

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"iter"
	"log"
	"os"
	"path/filepath"
	"sync"

	"github.com/hashicorp/raft"
	"github.com/klauspost/compress/s2"

	"mycelium/v7/localfs"
	"mycelium/v7/store"
)

// entryBytes bounds the pages in one log entry. A larger commit takes several,
// and a standby writes none of them before it has the last.
const entryBytes = 4 << 20

// An entry is a header, page numbers, then pages, compressed together.
const (
	headerSize = 16
	moreFollow = 1 // flag: the commit goes on in the next entry
)

func encode(p store.Pages) iter.Seq[[]byte] {
	return func(yield func([]byte) bool) {
		if len(p.No) == 0 {
			return
		}
		each := max(entryBytes/int(p.PageSize), 1)
		for at := 0; at < len(p.No); at += each {
			end := min(at+each, len(p.No))
			data := p.Data[at*int(p.PageSize) : end*int(p.PageSize)]
			raw := make([]byte, headerSize, headerSize+4*(end-at)+len(data))
			binary.LittleEndian.PutUint32(raw, p.Size)
			binary.LittleEndian.PutUint32(raw[4:], p.PageSize)
			binary.LittleEndian.PutUint32(raw[8:], uint32(end-at))
			if end < len(p.No) {
				raw[12] = moreFollow
			}
			for _, no := range p.No[at:end] {
				raw = binary.LittleEndian.AppendUint32(raw, no)
			}
			if !yield(s2.Encode(nil, append(raw, data...))) {
				return
			}
		}
	}
}

func decode(packed []byte) (p store.Pages, more bool, err error) {
	raw, err := s2.Decode(nil, packed)
	if err != nil {
		return p, false, err
	}
	if len(raw) < headerSize {
		return p, false, io.ErrUnexpectedEOF
	}
	p.Size, p.PageSize = binary.LittleEndian.Uint32(raw), binary.LittleEndian.Uint32(raw[4:])
	n := int(binary.LittleEndian.Uint32(raw[8:]))
	more = raw[12]&moreFollow != 0
	raw = raw[headerSize:]
	if len(raw) != n*(4+int(p.PageSize)) {
		return p, false, io.ErrUnexpectedEOF
	}
	for i := range n {
		p.No = append(p.No, binary.LittleEndian.Uint32(raw[4*i:]))
	}
	p.Data = raw[4*n:]
	return p, more, nil
}

// pageFile is a standby's queue database: whole pages written in log order.
// Writing a page twice is harmless, so a restart replays from any earlier
// point. A standby that can't write its file has nothing to offer and exits.
type pageFile struct {
	path string

	mu       sync.Mutex
	f        *os.File
	leads    uint64 // while SQLite writes the file: the term whose entries are its own
	basing   bool
	since    int           // bytes written since the last starting point
	part     []store.Pages // of a commit whose last entry is still to come
	partTerm uint64
}

// open creates the file only for a machine that still waits for its copy.
func (p *pageFile) open(create bool) (err error) {
	flags := os.O_RDWR
	if create {
		flags |= os.O_CREATE
	}
	p.f, err = os.OpenFile(p.path, flags, 0o600)
	return err
}

func (p *pageFile) close() error         { p.mu.Lock(); defer p.mu.Unlock(); return p.f.Close() }
func (p *pageFile) lead(term uint64)     { p.mu.Lock(); p.leads, p.part = term, nil; p.mu.Unlock() }
func (p *pageFile) baseHere(basing bool) { p.mu.Lock(); p.basing = basing; p.mu.Unlock() }
func (p *pageFile) due() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.leads == 0 && len(p.part) == 0 && p.since > 32<<20
}

func (p *pageFile) Apply(l *raft.Log) any {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.leads != 0 {
		if l.Term != p.leads {
			log.Fatalf("standby: another machine ran the queue meanwhile (term %d after %d)", l.Term, p.leads)
		}
		return nil
	}
	pages, more, err := decode(l.Data)
	if err != nil {
		log.Fatalf("standby: entry %d: %v", l.Index, err)
	}
	if l.Term != p.partTerm { // its leader died before the last entry
		p.part, p.partTerm = nil, l.Term
	}
	p.part = append(p.part, pages)
	if more {
		return nil
	}
	for _, pages := range p.part {
		if err := p.write(pages); err != nil {
			log.Fatalf("standby: %v", err)
		}
	}
	p.part = nil
	return nil
}

func (p *pageFile) write(s store.Pages) error {
	size := int64(s.PageSize)
	for i, no := range s.No {
		if _, err := p.f.WriteAt(s.Data[int64(i)*size:int64(i+1)*size], int64(no-1)*size); err != nil {
			return err
		}
	}
	p.since += len(s.Data)
	info, err := p.f.Stat()
	if err == nil && info.Size() > int64(s.Size)*size {
		err = p.f.Truncate(int64(s.Size) * size)
	}
	return err
}

type noCopy struct{}

func (noCopy) Persist(raft.SnapshotSink) error { return nil }
func (noCopy) Release()                        {}

// Snapshot copies nothing: the file itself is the snapshot once synced.
func (p *pageFile) Snapshot() (raft.FSMSnapshot, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.leads != 0 && !p.basing {
		return nil, errors.New("the queue is writing")
	}
	if len(p.part) != 0 {
		return nil, errors.New("a commit is half here")
	}
	p.since = 0
	return noCopy{}, p.f.Sync()
}

// Restore follows a received copy, which the store already put in place.
func (p *pageFile) Restore(in io.ReadCloser) error {
	in.Close()
	p.mu.Lock()
	defer p.mu.Unlock()
	p.f.Close()
	p.part = nil
	return p.open(false)
}

const baseName = "base.json"

// baseStore records from which entry on the log must be replayed. A copy sent
// to a new or long absent machine is the live file. Pages in it may be newer
// than the recorded entry, and the entries that follow bring the rest there.
type baseStore struct {
	dir  string
	live *pageFile // its descriptor reads the file: closing another would drop SQLite's locks
	mu   sync.Mutex
}

var errOlder = errors.New("standby: a newer starting point is already here")

// newer refuses to go back: the log is only kept from the last point on.
// The caller holds mu.
func (b *baseStore) newer(m raft.SnapshotMeta) error {
	all, err := b.List()
	if err == nil && len(all) == 1 && all[0].Index > m.Index {
		err = errOlder
	}
	return err
}

func (b *baseStore) file() string { return filepath.Join(b.dir, "queue.db") }

func (b *baseStore) save(m raft.SnapshotMeta) error {
	raw, err := json.Marshal(m)
	if err != nil {
		return err
	}
	return localfs.WriteDurable(filepath.Join(b.dir, baseName), raw)
}

func (b *baseStore) List() ([]*raft.SnapshotMeta, error) {
	raw, err := os.ReadFile(filepath.Join(b.dir, baseName))
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var m raft.SnapshotMeta
	return []*raft.SnapshotMeta{&m}, json.Unmarshal(raw, &m)
}

func (b *baseStore) Open(string) (*raft.SnapshotMeta, io.ReadCloser, error) {
	all, err := b.List()
	if err != nil {
		return nil, nil, err
	}
	if len(all) == 0 {
		return nil, nil, os.ErrNotExist
	}
	b.live.mu.Lock()
	defer b.live.mu.Unlock()
	info, err := b.live.f.Stat()
	if err != nil {
		return nil, nil, err
	}
	all[0].Size = info.Size()
	return all[0], io.NopCloser(io.NewSectionReader(b.live.f, 0, info.Size())), nil
}

func (b *baseStore) Create(v raft.SnapshotVersion, index, term uint64, c raft.Configuration, ci uint64, _ raft.Transport) (raft.SnapshotSink, error) {
	return &baseSink{b: b, m: raft.SnapshotMeta{Version: v, ID: fmt.Sprint(index), Index: index, Term: term, Configuration: c, ConfigurationIndex: ci}}, nil
}

type baseSink struct {
	b *baseStore
	m raft.SnapshotMeta
	f *os.File // a received copy
}

func (s *baseSink) ID() string { return s.m.ID }

func (s *baseSink) Write(p []byte) (n int, err error) {
	if s.f == nil {
		if s.f, err = os.OpenFile(filepath.Join(s.b.dir, "incoming"), os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o600); err != nil {
			return 0, err
		}
	}
	return s.f.Write(p)
}

func (s *baseSink) Close() error {
	if s.f != nil {
		if err := errors.Join(s.f.Sync(), s.f.Close()); err != nil {
			return err
		}
	}
	s.b.mu.Lock()
	defer s.b.mu.Unlock()
	if err := s.b.newer(s.m); err != nil {
		return err
	}
	if s.f != nil {
		if err := localfs.RenameDurable(s.f.Name(), s.b.file()); err != nil {
			return err
		}
	}
	return s.b.save(s.m)
}

func (s *baseSink) Cancel() error {
	if s.f == nil {
		return nil
	}
	return errors.Join(s.f.Close(), os.Remove(s.f.Name()))
}
