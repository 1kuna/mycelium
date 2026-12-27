package standby

import (
	"bytes"
	"cmp"
	"crypto/rand"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"iter"
	"log"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/hashicorp/raft"

	"mycelium/v7/localfs"
	"mycelium/v7/store"
)

// entryBytes bounds the pages in one log entry. A larger commit takes several,
// and a standby writes none of them before it has the last.
const entryBytes = 4 << 20

// An entry is a header, page numbers, then pages. They are encrypted (see
// store.Seal), so compression would gain nothing.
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
			if !yield(append(raw, data...)) {
				return
			}
		}
	}
}

func decode(raw []byte) (p store.Pages, more bool, err error) {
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

// pageFile is this machine's copy of the queue: whole pages, written in log
// order and by nobody but the log. SQLite never opens it. A leader's SQLite
// works on another copy, made for that run (see run), so that no program that
// opens the database can reach this one (#1176).
//
// It keeps a checksum of every page. They are saved with the starting point, so
// a restart can prove that each page is what the log left. Writing a page twice
// is harmless, so a restart replays from any earlier point. A member that can't
// write its file has nothing to offer and exits.
type pageFile struct {
	queue  *store.Claim
	prep   *prepared
	noPrep bool

	mu       sync.Mutex
	f        *os.File // nil until this machine has a copy
	pageSize int
	sums     []uint32
	leads    uint64        // the term in which this machine runs the queue
	since    int           // bytes written since the last starting point
	part     []store.Pages // of a commit whose last entry is still to come
	partTerm uint64
	last     uint64 // the term in which its newest pages were written
	digest   uint64 // of all of sums
	index    uint64 // the entry that digest is as of
	// What a leader compares the others' digests with: its own, as of each
	// entry since from. A copy it sends can hold pages of several.
	marks   []mark
	from    uint64
	sending int
	// Until this entry is applied again, a page can be newer than its checksum:
	// an earlier run wrote it. The log had every entry before the file did.
	until uint64
	newer map[uint32]bool // the pages that can be
	lost  error           // why there is no copy although the log is whole (see files)
}

func (p *pageFile) missing() error { p.mu.Lock(); defer p.mu.Unlock(); return p.lost }

type mark struct{ index, digest uint64 }

const keptMarks = 4096

// mix is one page's part in the digest: they are combined with exclusive or.
func mix(at int, sum uint32) uint64 { // splitmix64
	x := uint64(at)<<32 | uint64(sum)
	x = (x ^ x>>30) * 0xbf58476d1ce4e5b9
	x = (x ^ x>>27) * 0x94d049bb133111eb
	return x ^ x>>31
}

// size cuts sums, or fills them up with empty pages.
func (p *pageFile) size(pages int) {
	for blank := pageSum(make([]byte, p.pageSize)); len(p.sums) < pages; {
		p.digest ^= mix(len(p.sums), blank)
		p.sums = append(p.sums, blank)
	}
	for i := pages; i < len(p.sums); i++ {
		p.digest ^= mix(i, p.sums[i])
	}
	p.sums = p.sums[:pages]
}

func (p *pageFile) mark() {
	if len(p.marks) >= 2*keptMarks {
		p.marks = append(p.marks[:0], p.marks[keptMarks:]...)
	}
	p.marks = append(p.marks, mark{p.index, p.digest})
}

// at is how far this copy is, and what it then holds.
func (p *pageFile) at() mark { p.mu.Lock(); defer p.mu.Unlock(); return mark{p.index, p.digest} }

// same reports whether another machine's copy is what this leader's was at the
// same entry, if that can be told. A copy that was sent counts from an entry
// that may not be one with pages.
func (p *pageFile) same(other mark) (same, known bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	next, exact := slices.BinarySearchFunc(p.marks, other.index, func(m mark, index uint64) int { return cmp.Compare(m.index, index) })
	if !exact {
		next--
	}
	if next < 0 {
		return false, false
	}
	if p.marks[next].digest == other.digest {
		return true, true
	}
	past := exact || next < len(p.marks)-1 // or this copy may be behind the other
	return false, past && p.sending == 0 && other.index >= p.from
}

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

func pageSum(page []byte) uint32 { return crc32.Checksum(page, castagnoli) }

// chunk is how much of the file is read at once.
const chunk = 1 << 20

// open takes the copy that the starting point names.
func (p *pageFile) open(b base) error {
	f, err := os.OpenFile(p.queue.Copy(b.Copy), os.O_RDWR, 0)
	if errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("%w: this machine's copy of the queue: %w", store.ErrCorrupt, err)
	}
	if err != nil {
		return err
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.f != nil {
		if p.pageSize != b.PageSize {
			f.Close()
			return fmt.Errorf("the same queue changed page size from %d to %d", p.pageSize, b.PageSize)
		}
		p.f.Close()
	} else {
		p.pageSize = b.PageSize
	}
	p.f, p.sums, p.part, p.since, p.lost = f, b.sums, nil, 0, nil
	p.index, p.last, p.digest = b.Index, b.Term, 0
	for i, sum := range p.sums {
		p.digest ^= mix(i, sum)
	}
	return nil
}

func (p *pageFile) close() error {
	if w := p.takePrepared(); w != nil {
		w.f.Close()
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.f == nil {
		return nil
	}
	return p.f.Close()
}

// lead follows once every entry that was kept has been applied.
func (p *pageFile) lead(term uint64) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.leads, p.until, p.newer, p.from = term, 0, nil, p.index
	p.mark()
}

// proven reports whether every page must match its checksum by now.
func (p *pageFile) proven() bool { p.mu.Lock(); defer p.mu.Unlock(); return p.f != nil && p.until == 0 }

func (p *pageFile) Apply(l *raft.Log) any {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.leads != 0 && l.Term != p.leads {
		log.Fatalf("standby: another machine ran the queue meanwhile (term %d after %d)", l.Term, p.leads)
	}
	if p.lost != nil {
		return nil
	}
	if p.f == nil {
		log.Fatalf("standby: entry %d came before a copy of the queue", l.Index)
	}
	pages, more, err := decode(l.Data)
	if err != nil {
		log.Fatalf("standby: entry %d: %v", l.Index, err)
	}
	if l.Term != p.partTerm { // its leader died before the last entry
		p.part, p.partTerm = nil, l.Term
	}
	if p.part = append(p.part, pages); !more {
		for _, pages := range p.part {
			orEnd(p.write(pages))
		}
		p.part, p.index, p.last = nil, l.Index, l.Term
		if p.leads != 0 {
			p.mark()
		}
	}
	if l.Index >= p.until {
		p.until, p.newer = 0, nil
	}
	return nil
}

func (p *pageFile) write(s store.Pages) error {
	size := int(s.PageSize)
	if size != p.pageSize {
		return fmt.Errorf("a page of %d bytes among those of %d", size, p.pageSize)
	}
	p.size(max(len(p.sums), int(s.Size)))
	for i, no := range s.No {
		page := s.Data[i*size : (i+1)*size]
		if _, err := p.f.WriteAt(page, int64(no-1)*int64(size)); err != nil {
			return err
		}
		sum := pageSum(page)
		p.digest ^= mix(int(no-1), p.sums[no-1]) ^ mix(int(no-1), sum)
		p.sums[no-1] = sum
	}
	p.changed(s)
	p.since += len(s.Data)
	p.size(int(s.Size))
	info, err := p.f.Stat()
	if want := int64(s.Size) * int64(size); err == nil && info.Size() != want {
		err = p.f.Truncate(want)
	}
	return err
}

// read fills buf with the pages of f, or of the copy itself without one, from
// first on, counted from 0, and returns their bytes. None are left at io.EOF. It
// refuses a page that the log didn't leave there, except for the newer ones.
func (p *pageFile) read(f *os.File, first int, buf []byte, newer map[uint32]bool) ([]byte, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if f == nil {
		f = p.f
	}
	info, err := f.Stat()
	if err != nil {
		return nil, err
	}
	pages := len(p.sums)
	if newer != nil {
		pages = int(info.Size()) / p.pageSize
	} else if want := int64(pages) * int64(p.pageSize); info.Size() != want {
		return nil, fmt.Errorf("%w: %s has %d bytes, and the queue left %d", store.ErrCorrupt, f.Name(), info.Size(), want)
	}
	n := min(len(buf)/p.pageSize, pages-first)
	if n <= 0 {
		return nil, io.EOF
	}
	buf = buf[:n*p.pageSize]
	if _, err := f.ReadAt(buf, int64(first)*int64(p.pageSize)); err != nil {
		return nil, fmt.Errorf("read %s: %v", f.Name(), err) // no io.EOF: that would mean the end
	}
	for i := range n {
		if first+i >= len(p.sums) || newer[uint32(first+i+1)] {
			continue
		}
		if pageSum(buf[i*p.pageSize:(i+1)*p.pageSize]) != p.sums[first+i] {
			return nil, fmt.Errorf("%w: page %d of %s is not what the queue wrote there", store.ErrCorrupt, first+i+1, f.Name())
		}
	}
	return buf, nil
}

// copyTo reads and proves the whole file. After each piece it calls rest.
func (p *pageFile) copyTo(w io.Writer, rest func(time.Time, int) error) error {
	return p.proveTo(nil, w, rest, nil)
}

// proveTo does so with f, which should hold the same as the copy.
func (p *pageFile) proveTo(f *os.File, w io.Writer, rest func(time.Time, int) error, newer map[uint32]bool) error {
	buf := make([]byte, chunk)
	for first := 0; ; {
		start := time.Now()
		pages, err := p.read(f, first, buf, newer)
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err == nil {
			_, err = w.Write(pages)
		}
		if err == nil && rest != nil {
			err = rest(start, len(pages))
		}
		if err != nil {
			return err
		}
		first += len(pages) / p.pageSize
	}
}

// syncEvery bounds what waits for the disk at once. More would hold up every
// other sync there, the log's and watchDisk's too.
const syncEvery = 32 << 20

// run makes the database that SQLite works on while this machine leads.
// Until it is whole and has the time that store.Shipping asks for, its mode
// keeps other programs out. It calls gotOn as it goes.
func (p *pageFile) run(gotOn func()) (file string, made time.Time, err error) {
	w := p.takePrepared()
	var f *os.File
	if w != nil {
		f = w.f
		file = f.Name()
	} else if file, err = p.queue.NewRun(); err != nil {
		return "", made, err
	}
	p.mu.Lock()
	from, size := p.f.Name(), uint64(len(p.sums))*uint64(p.pageSize)
	p.mu.Unlock()
	rest := func(time.Time, int) error { gotOn(); return nil }
	if f != nil {
		err = errors.Join(p.repair(w, gotOn), f.Close())
	} else if localfs.Clone(from, file) == nil {
		if f, err = os.Open(file); err == nil {
			err = errors.Join(os.Chmod(file, 0), p.proveTo(f, io.Discard, rest, nil), f.Close())
		}
	} else if err = store.RoomFor(size+spareRoom, file); err == nil {
		if f, err = os.OpenFile(file, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0); err == nil {
			waits := 0
			err = errors.Join(p.copyTo(f, func(_ time.Time, n int) error {
				gotOn()
				if waits += n; waits < syncEvery {
					return nil
				}
				waits = 0
				return f.Sync()
			}), f.Close())
		}
	}
	if err == nil {
		err = os.Chtimes(file, time.Time{}, time.Unix(1e9, 0))
	}
	if err != nil {
		return "", made, err
	}
	info, err := os.Stat(file)
	if err != nil {
		return "", made, err
	}
	return file, info.ModTime(), os.Chmod(file, 0o600)
}

// due reports whether a restart would have much to replay. It syncs most of
// that first: during a snapshot, commits wait for the file.
func (p *pageFile) due() bool {
	p.mu.Lock()
	f, due := p.f, len(p.part) == 0 && p.since > 32<<20
	p.mu.Unlock()
	if due {
		orEnd(f.Sync()) // asked again, it could say that all is well although the pages are gone
	}
	return due
}

// Snapshot copies nothing: the file itself is the snapshot once synced.
func (p *pageFile) Snapshot() (raft.FSMSnapshot, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.f == nil {
		return nil, errors.New("no copy is here yet")
	}
	if len(p.part) != 0 {
		return nil, errors.New("a commit is half here")
	}
	if p.until != 0 {
		return nil, errors.New("what an earlier run wrote is still being replayed")
	}
	p.since = 0
	orEnd(p.f.Sync())
	return copyState{copyID(p.f.Name()), p.pageSize, slices.Clone(p.sums)}, nil
}

// Restore follows a received copy, which the store already put in place. There is
// no way back from that.
func (p *pageFile) Restore(in io.ReadCloser) error {
	in.Close()
	b, err := (&baseStore{queue: p.queue}).load()
	if err == nil {
		err = p.open(*b)
	}
	if err == nil {
		p.mu.Lock()
		p.until, p.newer = 0, nil
		p.mu.Unlock()
		err = removeOthers(p.queue, b.Copy)
	}
	orEnd(err)
	return nil
}

// removeOthers removes copies that never became this machine's or no longer
// are, and starting points that were cut short.
func removeOthers(q *store.Claim, id string) error {
	all, err := q.Copies()
	parts, failed := filepath.Glob(filepath.Join(q.Dir(), baseName+".tmp-*"))
	all, err = append(all, parts...), errors.Join(err, failed)
	for _, path := range all {
		if path != q.Copy(id) {
			err = errors.Join(err, os.Remove(path))
		}
	}
	return err
}

// copyState is the file at a starting point.
type copyState struct {
	Copy     string
	PageSize int
	sums     []uint32
}

func (s copyState) Persist(sink raft.SnapshotSink) error { sink.(*baseSink).copyState = s; return nil }
func (copyState) Release()                               {}

func copyID(path string) string {
	return strings.TrimSuffix(strings.TrimPrefix(filepath.Base(path), "copy-"), ".db")
}

// summing collects the checksums of a database that passes through it.
type summing struct {
	copyState
	rest []byte
}

func (s *summing) Write(b []byte) (int, error) {
	s.rest = append(s.rest, b...)
	if s.PageSize == 0 {
		if len(s.rest) < 18 {
			return len(b), nil
		}
		// https://www.sqlite.org/fileformat2.html#page_size
		if s.PageSize = int(binary.BigEndian.Uint16(s.rest[16:])); s.PageSize == 1 {
			s.PageSize = 1 << 16
		}
		if s.PageSize < 512 {
			return 0, errors.New("standby: this is no database")
		}
	}
	at := 0
	for ; len(s.rest)-at >= s.PageSize; at += s.PageSize {
		s.sums = append(s.sums, pageSum(s.rest[at:at+s.PageSize]))
	}
	s.rest = append(s.rest[:0], s.rest[at:]...)
	return len(b), nil
}

func (s *summing) state() (copyState, error) {
	if len(s.sums) == 0 || len(s.rest) != 0 {
		return copyState{}, fmt.Errorf("standby: a database ends within a page: %w", io.ErrUnexpectedEOF)
	}
	return s.copyState, nil
}

const baseName = "base"

// base is the starting point: the entry after which the log must be replayed,
// the copy that has everything up to there, and that copy's checksums. One
// rename puts all of it in place.
type base struct {
	raft.SnapshotMeta
	copyState
}

// baseStore keeps the starting point. A copy sent to a new or long absent
// machine is the live file. Pages in it may be newer than the recorded entry,
// and the entries that follow bring the rest there.
type baseStore struct {
	queue    *store.Claim
	live     *pageFile
	open     int
	catching map[raft.ServerID]uint64
	room     func() bool // whether an active transfer may retain more log
	log      *raftLog
	mu       sync.Mutex
	fail     func(error)                       // ends the member
	noted    atomic.Pointer[raft.SnapshotMeta] // the log's note of it, once the file is lost
}

var (
	errOlder = errors.New("standby: a newer starting point is already here")
	errHere  = errors.New("standby: what this copy holds is already here")
	errAgain = errors.New("this computer got a whole new copy of the queue, and starts again with it")
)

// at is the starting point, or nil before there is one.
func (b *baseStore) at() (*raft.SnapshotMeta, error) {
	all, err := b.List()
	if err != nil || len(all) == 0 {
		return nil, err
	}
	return all[0], nil
}

// newer refuses to go back: the log is only kept from the last point on.
// The caller holds mu.
func (b *baseStore) newer(m raft.SnapshotMeta) error {
	at, err := b.at()
	if err == nil && at != nil && at.Index > m.Index {
		err = errOlder
	}
	return err
}

// take puts a received copy in place of this one and its log. A copy can come
// late, after its sender gave up on it and sent another. The entries that
// followed since were confirmed and must stay, so one that brings nothing is
// refused. The caller holds mu.
func (b *baseStore) take(received base) error {
	last, err := b.log.LastIndex()
	if err != nil {
		return err
	}
	if here, err := b.log.has(received.Index, received.Term); err != nil {
		return err
	} else if here {
		return errHere
	}
	if at, err := b.at(); err != nil {
		return err
	} else if at != nil && at.Index == received.Index && last > received.Index {
		return errHere
	}
	// The log goes only once the copy is in place. After a crash in between,
	// raftLog.follow drops it.
	orEnd(b.save(received))
	b.log.clear(&received.SnapshotMeta)
	orEnd(hint{Servers: received.Configuration.Servers}.keep(b.queue))
	b.noted.Store(nil)
	if last >= received.Index { // raft would go on believing that it has these entries
		b.fail(errAgain)
		return errAgain
	}
	return nil
}

// save writes a line of JSON, the checksums, and a checksum of all that.
func (b *baseStore) save(at base) error {
	raw, err := json.Marshal(at)
	if err != nil {
		return err
	}
	raw = append(raw, '\n')
	for _, sum := range at.sums {
		raw = binary.LittleEndian.AppendUint32(raw, sum)
	}
	return localfs.WriteDurable(filepath.Join(b.queue.Dir(), baseName), binary.LittleEndian.AppendUint32(raw, pageSum(raw)))
}

// load returns nil before there is a starting point.
func (b *baseStore) load() (*base, error) {
	path := filepath.Join(b.queue.Dir(), baseName)
	raw, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	end := len(raw) - 4
	line := bytes.IndexByte(raw, '\n') + 1
	if end < line || line == 0 || (end-line)%4 != 0 || pageSum(raw[:end]) != binary.LittleEndian.Uint32(raw[end:]) {
		return nil, fmt.Errorf("%w: %s is not what the queue wrote there", store.ErrCorrupt, path)
	}
	at := &base{}
	if err := json.Unmarshal(raw[:line], at); err != nil {
		return nil, err
	}
	for raw = raw[line:end]; len(raw) != 0; raw = raw[4:] {
		at.sums = append(at.sums, binary.LittleEndian.Uint32(raw))
	}
	return at, nil
}

func (b *baseStore) List() ([]*raft.SnapshotMeta, error) {
	if at := b.noted.Load(); at != nil {
		return []*raft.SnapshotMeta{at}, nil
	}
	at, err := b.load()
	if err != nil || at == nil {
		return nil, err
	}
	return []*raft.SnapshotMeta{&at.SnapshotMeta}, nil
}

// Open has raft send the live file, proven page by page.
func (b *baseStore) Open(string) (*raft.SnapshotMeta, io.ReadCloser, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if err := b.live.missing(); err != nil {
		return nil, nil, err
	}
	at, err := b.load()
	if err != nil {
		return nil, nil, err
	}
	if at == nil {
		return nil, nil, os.ErrNotExist
	}
	b.live.mu.Lock()
	size, newer := int64(len(b.live.sums))*int64(b.live.pageSize), b.live.newer
	if newer != nil {
		// An earlier run wrote some of what follows. This machine can only tell how
		// much once a majority has that, and the receiver may be needed for one. It
		// gets those entries as well, and writes the same pages again.
		info, err := b.live.f.Stat()
		if err != nil {
			b.live.mu.Unlock()
			return nil, nil, err
		}
		size = info.Size() / int64(b.live.pageSize) * int64(b.live.pageSize)
	}
	at.Size = size
	b.live.sending++
	b.live.mu.Unlock()
	r, w := io.Pipe()
	go func() {
		err := b.live.proveTo(nil, w, nil, newer)
		b.live.mu.Lock()
		b.live.sending--
		b.live.from = b.live.index
		b.live.mu.Unlock()
		w.CloseWithError(err)
	}()
	// The file can grow meanwhile. The entries that follow bring the rest.
	b.open++
	return &at.SnapshotMeta, &transfer{Reader: io.LimitReader(r, at.Size), stream: r, b: b}, nil
}

func (b *baseStore) Create(v raft.SnapshotVersion, index, term uint64, c raft.Configuration, ci uint64, _ raft.Transport) (raft.SnapshotSink, error) {
	return &baseSink{b: b, base: base{SnapshotMeta: raft.SnapshotMeta{Version: v, ID: fmt.Sprint(index), Index: index, Term: term, Configuration: c, ConfigurationIndex: ci}}}, nil
}

type baseSink struct {
	b *baseStore
	base
	f    *os.File // a received copy
	seen summing
}

func (s *baseSink) ID() string { return s.SnapshotMeta.ID }

func (s *baseSink) Write(p []byte) (n int, err error) {
	if s.f == nil {
		s.seen.Copy = rand.Text()
		if s.f, err = os.OpenFile(s.b.queue.Copy(s.seen.Copy), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600); err != nil {
			return 0, err
		}
	}
	if _, err := s.seen.Write(p); err != nil {
		return 0, err
	}
	return s.f.Write(p)
}

// Close puts the starting point in place. If it fails, this machine goes on
// as it was: raft keeps the log that a newer point would have shortened.
func (s *baseSink) Close() (err error) {
	if s.f != nil {
		if err = s.received(); err != nil && !errors.Is(err, errAgain) { // with which the copy is in place
			err = errors.Join(err, os.Remove(s.f.Name())) // raft doesn't call Cancel now
		}
		return err
	}
	s.b.mu.Lock()
	defer s.b.mu.Unlock()
	if err := s.b.newer(s.SnapshotMeta); err != nil {
		return err
	}
	if s.b.holding() {
		return raft.ErrNothingNewToSnapshot
	}
	if err := s.b.save(s.base); err != nil {
		return err
	}
	s.b.log.note(&s.SnapshotMeta)
	return nil
}

func (s *baseSink) received() (err error) {
	if err := errors.Join(s.f.Sync(), s.f.Close(), localfs.SyncParent(s.f.Name())); err != nil {
		return err
	}
	if s.copyState, err = s.seen.state(); err != nil {
		return err
	}
	s.b.mu.Lock()
	defer s.b.mu.Unlock()
	if err := s.b.newer(s.SnapshotMeta); err != nil {
		return err
	}
	return s.b.take(s.base)
}

func (s *baseSink) Cancel() error {
	if s.f == nil {
		return nil
	}
	return errors.Join(s.f.Close(), os.Remove(s.f.Name()))
}
