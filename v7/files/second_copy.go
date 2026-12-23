package files

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"iter"
	"log"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/localfs"
)

// scanEvery spaces full comparisons of the index with both disks. Files
// are followed as they land and go; the comparison catches the rest.
const scanEvery = time.Hour

// storedFile is one file the queue keeps: a blob its index names, or a
// project wheel, which has no index row and never expires.
type storedFile struct {
	contract.FileRef
	wheel string // path below the store's root; empty for a blob
}

func blobFile(ref contract.FileRef) storedFile { return storedFile{FileRef: ref} }

// path is the file's name below either root.
func (f storedFile) path() string {
	if f.wheel != "" {
		return f.wheel
	}
	return blobPath("", f.SHA256)
}

func (f storedFile) key() string {
	if f.wheel != "" {
		return f.wheel
	}
	return f.SHA256
}

func (f storedFile) open(root string) (*os.File, os.FileInfo, error) {
	if f.wheel == "" {
		file, info, _, err := openBlob(root, f.SHA256, f.SizeBytes)
		return file, info, err
	}
	file, err := os.Open(filepath.Join(root, f.wheel))
	if missing(err) {
		return nil, nil, nil
	}
	if err != nil {
		return nil, nil, err
	}
	file, info, _, err := checkedBlob(file, f.SizeBytes)
	return file, info, err
}

// fileCopies is where one file's bytes are.
type fileCopies struct {
	file   storedFile
	hot    bool
	bad    bool // the local copy could not be read back
	cold   *coldCopy
	rotten fs.FileInfo // the share's file failed its check and needs replacing
}

func (f fileCopies) hotGood() bool  { return f.hot && !f.bad }
func (f fileCopies) coldGood() bool { return f.cold != nil && f.cold.checked }

// copyList follows which files the share still lacks. mu is never held
// across disk or share I/O.
type copyList struct {
	wake chan struct{} // a file landed

	mu        sync.Mutex
	files     map[string]*fileCopies
	touched   map[string]bool // keys that changed during a scan; nil outside one
	landings  bool            // files landed since the checkpoints were last read
	urgent    []storedFile
	fresh     []storedFile
	backlog   []storedFile
	held      []storedFile       // no room or busy: tried again next minute
	unchecked []storedFile       // found on the share: read back once, after all copying
	unindexed []contract.FileRef // on the share under no index row

	scanned    bool
	state      string
	reason     string
	lastCopied time.Time

	// The driver's own, used by one goroutine.
	nextScan, nextDemote time.Time
	skipped              bool // the share refused some file since the last scan
	proven               provenCopies
}

func (l *copyList) entry(file storedFile) *fileCopies {
	key := file.key()
	if l.touched != nil {
		l.touched[key] = true
	}
	f := l.files[key]
	if f == nil {
		f = &fileCopies{file: file}
		l.files[key] = f
	}
	return f
}

func (l *copyList) landed(file storedFile) {
	l.mu.Lock()
	f := l.entry(file)
	f.file, f.hot, f.bad = file, true, false
	l.mu.Unlock()
	l.queue(file)
}

// queue asks for a copy of file ahead of the backlog.
func (l *copyList) queue(file storedFile) {
	l.mu.Lock()
	l.fresh, l.landings = append(l.fresh, file), true
	l.mu.Unlock()
	select {
	case l.wake <- struct{}{}:
	default:
	}
}

func (l *copyList) copied(file storedFile, c coldCopy) {
	l.mu.Lock()
	defer l.mu.Unlock()
	f := l.entry(file)
	f.cold, f.rotten = &c, nil
	if !c.checked {
		l.unchecked = append(l.unchecked, file)
	}
}

// change edits a file already followed. One that isn't stays unknown.
func (l *copyList) change(key string, edit func(*fileCopies)) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if f := l.files[key]; f != nil {
		edit(l.entry(f.file))
	}
}

func (l *copyList) hotGone(key string)  { l.change(key, func(f *fileCopies) { f.hot = false }) }
func (l *copyList) coldGone(key string) { l.change(key, func(f *fileCopies) { f.cold = nil }) }

// expired follows the removal of a blob's bytes. The same bytes may have
// been stored again meanwhile, and those need a copy of their own.
func (l *copyList) expired(sha string) {
	l.mu.Lock()
	f := l.files[sha]
	again := f != nil && f.hot
	if f != nil {
		f = l.entry(f.file)
		f.cold, f.rotten = nil, nil
		if !again {
			delete(l.files, sha)
		}
	}
	l.mu.Unlock()
	if again {
		l.queue(f.file)
	}
}

func (l *copyList) get(key string) fileCopies {
	l.mu.Lock()
	defer l.mu.Unlock()
	if f := l.files[key]; f != nil {
		return *f
	}
	return fileCopies{}
}

func (l *copyList) cold(key string) (coldCopy, bool) {
	if f := l.get(key); f.cold != nil {
		return *f.cold, true
	}
	return coldCopy{}, false
}

// doubled yields the share's copy of each blob that is on both disks.
func (l *copyList) doubled() iter.Seq[coldCopy] {
	return func(yield func(coldCopy) bool) {
		l.mu.Lock()
		defer l.mu.Unlock()
		for _, f := range l.files {
			if f.file.wheel == "" && f.hotGood() && f.cold != nil && !yield(*f.cold) {
				return
			}
		}
	}
}

// skip reports an error that belongs to this one file, on either disk. The
// others go on, and the next scan tries it again.
func (l *copyList) skip(file storedFile, err error) bool {
	var source sourceError
	var entry entryError
	switch {
	case errors.As(err, &source):
		log.Printf("queue: could not read the local copy of %s for its second copy: %v", file.key(), err)
		l.change(file.key(), func(f *fileCopies) { f.bad = true })
	case errors.As(err, &entry):
		log.Printf("queue: skipped the share's copy of %s: %v", file.key(), err)
		l.skipped = true
	default:
		return false
	}
	return true
}

// entryError is one name on the share that fails while the share works.
type entryError struct{ error }

func (e entryError) Unwrap() error { return e.error }

func (c *ColdTier) entryError(root *os.Root, err error) error {
	if err == nil || c.checkVolume(root) != nil {
		return err
	}
	return entryError{err}
}

func (l *copyList) report(state string, err error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.state, l.reason = state, ""
	if err != nil {
		l.reason = copyReason(err)
	}
}

// copyReason keeps private paths out of health. The log has the cause.
func copyReason(err error) string {
	var floor *nasFloorError
	if errors.As(err, &floor) {
		return floor.Error()
	}
	return "the share or the file index is unavailable, see queue log"
}

// pass makes room if the local disk is short and copies what the share
// lacks, then spends one step on files already there. It reports whether
// more work is ready at once.
func (c *ColdTier) pass(ctx context.Context, paused func() bool) (bool, error) {
	l := &c.copies
	if err := c.makeRoom(ctx, paused); err != nil {
		return false, err
	}
	if now := c.clock.Now(); !now.Before(l.nextScan) {
		if err := c.scan(ctx, paused); err != nil {
			return false, err
		}
		l.nextScan = now.Add(scanEvery)
	}
	root, err := c.openShare()
	if err != nil {
		return false, err
	}
	defer root.Close()
	if err := c.copyMissing(ctx, root, paused); err != nil {
		return false, err
	}
	switch file, found := c.nextUnchecked(); {
	case len(l.unindexed) > 0:
		if found {
			l.unchecked = append(l.unchecked, file)
		}
		return true, c.adoptNext(ctx, root, paused)
	case found:
		return true, c.checkCopy(ctx, root, file, paused)
	}
	switch {
	case l.held != nil: // a hold keeps its reason
	case l.skipped:
		l.report("waiting", errors.New("the share refused a file"))
	default:
		l.report("ready", nil)
	}
	return false, nil
}

// openShare compares both disks again once a share that was away returns:
// it may not hold what it did.
func (c *ColdTier) openShare() (*os.Root, error) {
	root, err := c.open()
	if err != nil {
		c.copies.nextScan = time.Time{}
	}
	return root, err
}

func (c *ColdTier) makeRoom(ctx context.Context, paused func() bool) error {
	l := &c.copies
	now := c.clock.Now()
	if now.Before(l.nextDemote) {
		return nil
	}
	l.nextDemote = now.Add(time.Minute)
	l.mu.Lock()
	l.backlog, l.held = append(l.held, l.backlog...), nil
	l.mu.Unlock()
	count, bytes, err := c.demote(ctx, paused)
	if count > 0 {
		log.Printf("queue: cold tier demoted %d verified blobs (%d content bytes)", count, bytes)
	}
	return err
}

// copyMissing gives every file without a copy one, making room on time in
// between: room for uploads comes before a backlog that can take hours.
func (c *ColdTier) copyMissing(ctx context.Context, root *os.Root, paused func() bool) error {
	l := &c.copies
	for {
		if err := c.makeRoom(ctx, paused); err != nil {
			return err
		}
		file, ok := c.nextMissing()
		if !ok {
			return nil
		}
		l.report("copying", nil)
		if err := ctx.Err(); err != nil || paused() {
			l.hold(file)
			return errors.Join(err, errColdPaused)
		}
		prepared, err := c.saveOne(ctx, root, file, paused)
		var floor *nasFloorError
		switch {
		case prepared, l.skip(file, err):
		case errors.As(err, &floor) && !floor.atFloor():
			l.hold(file) // a smaller file may still fit
			l.report("waiting", err)
		default:
			l.hold(file) // with no error it expired or changed, which next minute settles
			if err != nil {
				return err
			}
		}
	}
}

func (c *ColdTier) saveOne(ctx context.Context, root *os.Root, file storedFile, paused func() bool) (prepared bool, err error) {
	src, info, err := file.open(c.hot.root)
	if err != nil {
		return false, sourceError{err}
	}
	if src == nil {
		c.copies.hotGone(file.key())
		return false, nil
	}
	defer src.Close()
	current, err := c.shared(root, file)
	if err != nil {
		return false, err
	}
	if r := c.copies.get(file.key()).rotten; r != nil && current != nil && sameCopy(r, current) {
		current = nil
	}
	return c.save(ctx, root, src, info, file, current, paused, func() bool { return true })
}

// shared looks up file's name on the share.
func (c *ColdTier) shared(root *os.Root, file storedFile) (fs.FileInfo, error) {
	info, err := root.Lstat(file.path())
	if missing(err) {
		return nil, nil
	}
	if err == nil && !info.Mode().IsRegular() {
		err = errors.New("not a regular file")
	}
	if err != nil {
		return nil, c.entryError(root, err)
	}
	return info, nil
}

func sameCopy(a, b fs.FileInfo) bool {
	return os.SameFile(a, b) && a.Size() == b.Size() && a.ModTime().Equal(b.ModTime())
}

func (l *copyList) hold(file storedFile) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.held = append(l.held, file)
}

// nextMissing picks the next file to copy: what an unfinished job would
// resume from, then new files, then the backlog.
func (c *ColdTier) nextMissing() (storedFile, bool) {
	l := &c.copies
	l.mu.Lock()
	refresh := l.landings
	l.landings = false
	l.mu.Unlock()
	if refresh {
		if live, err := c.index.LiveCheckpoints(); err != nil {
			log.Printf("queue: could not read live checkpoints, copying in order: %v", err)
		} else {
			urgent := make([]storedFile, len(live))
			for i, ref := range live {
				urgent[i] = blobFile(ref)
			}
			l.mu.Lock()
			l.urgent = urgent
			l.mu.Unlock()
		}
	}
	return l.next(func(f *fileCopies) bool { return f.hotGood() && f.cold == nil }, &l.urgent, &l.fresh, &l.backlog)
}

// nextUnchecked picks a copy that was found rather than made here, or a
// wheel the queue's disk lacks: with no index row and no expiry, nothing
// else would bring it back.
func (c *ColdTier) nextUnchecked() (storedFile, bool) {
	l := &c.copies
	return l.next(func(f *fileCopies) bool {
		return f.cold != nil && (!f.cold.checked || f.file.wheel != "" && !f.hot)
	}, &l.unchecked)
}

func (l *copyList) next(want func(*fileCopies) bool, lists ...*[]storedFile) (storedFile, bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, list := range lists {
		for len(*list) > 0 {
			file := (*list)[0]
			*list = (*list)[1:]
			if f := l.files[file.key()]; f != nil && want(f) {
				return f.file, true
			}
		}
	}
	return storedFile{}, false
}

// readBack reads one file on the share whole. That can take long, so after
// each MiB it lets new files and local headroom go first.
func (c *ColdTier) readBack(ctx context.Context, root *os.Root, file storedFile, paused func() bool) error {
	t := newTurn(ctx, c.clock, nil, func() bool { return true })
	defer t.end()
	t.between = func() error {
		if paused() {
			return interruption{errColdPaused}
		}
		if err := c.copyMissing(ctx, root, paused); err != nil {
			return interruption{err}
		}
		return nil
	}
	return c.verify(root, file.path(), file.FileRef, ctx, t)
}

// interruption is an error of the work let in, not of the file being read.
type interruption struct{ error }

func (e interruption) Unwrap() error { return e.error }

func interrupted(ctx context.Context, err error) bool {
	var other interruption
	return ctx.Err() != nil || errors.As(err, &other)
}

// checkCopy reads back a copy this queue only found by name and size, once.
// A bad one is made again from the local file.
func (c *ColdTier) checkCopy(ctx context.Context, root *os.Root, file storedFile, paused func() bool) error {
	l := &c.copies
	l.report("checking", nil)
	before, err := c.shared(root, file)
	if err == nil && before != nil {
		if err = c.readBack(ctx, root, file, paused); err == nil {
			var after fs.FileInfo
			if after, err = c.shared(root, file); err == nil && after != nil && !sameCopy(before, after) {
				return nil // replaced meanwhile
			}
		}
	}
	switch {
	case interrupted(ctx, err):
		l.mu.Lock()
		l.unchecked = append(l.unchecked, file)
		l.mu.Unlock()
		return err
	case err == nil && before != nil:
		l.proven.add(file, before)
		l.change(file.key(), func(f *fileCopies) {
			if f.cold != nil && sameCopy(f.cold.info, before) {
				f.cold.checked = true
			}
		})
		if file.wheel != "" && !l.get(file.key()).hot {
			return c.returnWheel(ctx, root, file)
		}
		return nil
	case err != nil && !missing(err) && c.checkVolume(root) != nil:
		return err
	case err != nil && !missing(err):
		log.Printf("queue: the share's copy of %s is bad: %v", file.key(), err)
	}
	l.change(file.key(), func(f *fileCopies) { f.cold, f.rotten = nil, before })
	if l.get(file.key()).hotGood() {
		l.queue(file)
	}
	return nil
}

// returnWheel puts a wheel the queue's disk lost back on it.
func (c *ColdTier) returnWheel(ctx context.Context, root *os.Root, file storedFile) error {
	src, err := root.Open(file.path())
	if err != nil {
		return err
	}
	defer src.Close()
	if err := c.hot.putProjectWheel(ctx, c.budget.reader(ctx, src), filepath.Join(c.hot.root, file.wheel), file.FileRef); err != nil {
		log.Printf("queue: could not bring %s back from the share yet: %v", file.wheel, err)
	}
	return ctx.Err()
}

// scan compares the index with the names and sizes on both disks. It reads
// no contents.
func (c *ColdTier) scan(ctx context.Context, paused func() bool) error {
	root, err := c.openShare()
	if err != nil {
		return err
	}
	defer root.Close()
	local, err := os.OpenRoot(c.hot.root)
	if err != nil {
		return err
	}
	defer local.Close()
	l := &c.copies
	l.mu.Lock()
	l.touched = map[string]bool{}
	l.mu.Unlock()
	defer func() {
		l.mu.Lock()
		l.touched = nil
		l.mu.Unlock()
	}()
	stop := func() error {
		if paused() {
			return errColdPaused
		}
		return ctx.Err()
	}
	cold, err := listFiles(root, "blobs", stop)
	if err != nil {
		return err
	}
	coldWheels, err := listFiles(root, wheelsFolder, stop)
	if err != nil {
		return err
	}
	if err := c.checkVolume(root); err != nil {
		return err
	}
	hotWheels, err := listFiles(local, wheelsFolder, stop)
	if err != nil {
		return err
	}
	hot, _ := c.hot.list()
	refs, err := c.index.OldestFiles() // after the share, so its new files have their rows
	if err != nil {
		return err
	}
	l.proven.load(c.hot.root)
	l.skipped = false

	files := make([]storedFile, 0, len(refs)+len(coldWheels))
	for _, ref := range refs {
		files = append(files, blobFile(ref))
	}
	for path, info := range coldWheels {
		cold[path] = info
		if hotWheels[path] == nil {
			files = append(files, wheelFile(path, info.Size()))
		}
	}
	for path, info := range hotWheels {
		hot[path] = info.Size()
		files = append(files, wheelFile(path, info.Size()))
	}

	ready := c.clock.Now().Add(coldMinAge)
	l.mu.Lock()
	defer l.mu.Unlock()
	old := l.files
	l.files = make(map[string]*fileCopies, len(files))
	l.unchecked = nil
	for _, file := range files {
		key := file.key()
		info := cold[key]
		delete(cold, key)
		if l.touched[key] {
			continue // the events since are newer than the listings
		}
		f := &fileCopies{file: file}
		size, here := hot[key]
		f.hot = here && size == file.SizeBytes
		if info != nil && info.Size() == file.SizeBytes {
			f.cold = &coldCopy{info: info, ready: ready, checked: l.proven.has(file, info)}
			if was := old[key]; was != nil && was.cold != nil && sameCopy(was.cold.info, info) {
				f.cold = was.cold
			}
		}
		l.files[key] = f
	}
	for key := range l.touched {
		if f := old[key]; f != nil {
			l.files[key] = f
		}
		delete(cold, key)
	}
	l.backlog, l.held, l.unindexed = files, nil, nil
	l.unchecked = slices.Clone(files)
	if !c.restoring.Load() {
		for sha, info := range cold {
			l.unindexed = append(l.unindexed, contract.FileRef{SHA256: sha, SizeBytes: info.Size()})
		}
	}
	l.scanned, l.landings = true, true
	return l.proven.save(l.files)
}

// listFiles finds the regular files named by a digest one folder below dir.
// It keys blobs by digest and wheels by path. A name that can't be read is
// logged and left out: copying to it decides what is wrong with it.
func listFiles(root *os.Root, dir string, stop func() error) (map[string]fs.FileInfo, error) {
	out := map[string]fs.FileInfo{}
	parents, err := readDir(root, dir)
	if err != nil {
		return nil, err
	}
	for _, parent := range parents {
		if err := stop(); err != nil {
			return nil, err
		}
		folder := filepath.Join(dir, parent.Name())
		names, err := readDir(root, folder)
		if err != nil {
			log.Printf("queue: could not list %s for second copies: %v", folder, err)
			continue
		}
		for _, name := range names {
			if !validSHA(name.Name()) {
				continue
			}
			path := filepath.Join(folder, name.Name())
			info, err := root.Lstat(path)
			if err != nil && !missing(err) {
				log.Printf("queue: could not read %s for second copies: %v", path, err)
			}
			if err != nil || !info.Mode().IsRegular() {
				continue
			}
			key := name.Name()
			if dir == wheelsFolder {
				key = path
			}
			out[key] = info
		}
	}
	return out, nil
}

func readDir(root *os.Root, name string) ([]os.DirEntry, error) {
	dir, err := root.Open(name)
	if missing(err) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	defer dir.Close()
	return dir.ReadDir(-1)
}

// provenCopies remembers across restarts which copies on the share held the
// right bytes. The record is on the queue's own disk, so a queue that lost
// its disk checks every copy again.
type provenCopies struct {
	path string
	seen map[string]string
}

const provenName = "file-store.checked"

func stamp(info fs.FileInfo) string {
	return fmt.Sprintf("%d %d", info.Size(), info.ModTime().UnixNano())
}

func (p *provenCopies) load(root string) {
	if p.seen != nil {
		return
	}
	p.path, p.seen = filepath.Join(root, provenName), map[string]string{}
	data, err := os.ReadFile(p.path)
	if err != nil && !missing(err) {
		log.Printf("queue: checking every second copy again: %v", err)
	}
	for line := range strings.Lines(string(data)) {
		// A line cut short by a crash doesn't match any file.
		if key, stamp, ok := strings.Cut(strings.TrimSuffix(line, "\n"), " "); ok {
			p.seen[key] = stamp
		}
	}
}

func (p *provenCopies) has(file storedFile, info fs.FileInfo) bool {
	return p.seen[file.key()] == stamp(info)
}

// add records one copy. Losing the line costs a second check.
func (p *provenCopies) add(file storedFile, info fs.FileInfo) {
	if p.seen == nil {
		return // the first scan loads the record
	}
	p.seen[file.key()] = stamp(info)
	f, err := os.OpenFile(p.path, os.O_WRONLY|os.O_APPEND|os.O_CREATE, 0o600)
	if err == nil {
		_, err = fmt.Fprintf(f, "%s %s\n", file.key(), stamp(info))
		err = errors.Join(err, f.Close())
	}
	if err != nil {
		log.Printf("queue: could not record a checked second copy: %v", err)
	}
}

// save drops the lines of files that are gone.
func (p *provenCopies) save(files map[string]*fileCopies) error {
	var out bytes.Buffer
	clear(p.seen)
	for key, f := range files {
		if f.coldGood() {
			p.seen[key] = stamp(f.cold.info)
			fmt.Fprintf(&out, "%s %s\n", key, p.seen[key])
		}
	}
	return writeAtomic(p.path, out.Bytes())
}

// adoptNext gives one unindexed file on the share an index row. A database
// restored from a backup has no rows for files stored after it. With a row
// the file can be read and named again, and ordinary retention removes it.
func (c *ColdTier) adoptNext(ctx context.Context, root *os.Root, paused func() bool) error {
	l := &c.copies
	ref := l.unindexed[len(l.unindexed)-1]
	l.mu.Lock()
	l.unindexed = l.unindexed[:len(l.unindexed)-1]
	l.mu.Unlock()
	l.report("indexing", nil)
	file := blobFile(ref)
	owed, err := c.index.ReclaimPending(ref.SHA256)
	if err != nil || owed {
		return err // expired: its removal is already ordered
	}
	err = c.readBack(ctx, root, file, paused)
	if missing(err) {
		return nil
	}
	damaged := errors.Is(err, ErrIntegrity)
	if err != nil && !damaged {
		if !interrupted(ctx, err) && l.skip(file, c.entryError(root, err)) {
			return nil
		}
		return err
	}
	if _, busy := c.mutations.LoadOrStore(ref.SHA256, struct{}{}); busy {
		return nil
	}
	defer c.mutations.Delete(ref.SHA256)
	release, err := c.hot.lockPublication(ctx, ref.SHA256)
	if err != nil {
		return err
	}
	defer release()
	info, err := c.shared(root, file)
	if err != nil || info == nil {
		return err
	}
	if _, indexed, err := c.index.IndexedFile(ref.SHA256); indexed || err != nil {
		return err
	}
	if owed, err := c.index.ReclaimPending(ref.SHA256); owed || err != nil {
		return err
	}
	if damaged {
		log.Printf("queue: removed damaged file %s from the share: no index row names it", ref.SHA256)
		return root.Remove(file.path())
	}
	if err := c.checkVolume(root); err != nil {
		return err
	}
	if c.hot.stored != nil {
		if err := c.hot.stored(ref); err != nil {
			return err
		}
	}
	if err := unlink(c.hot.gonePath(ref.SHA256)); err != nil {
		return err
	}
	log.Printf("queue: indexed file %s (%d bytes) found on the share; retention removes it unless a job names it", ref.SHA256, ref.SizeBytes)
	l.proven.add(file, info)
	l.copied(file, coldCopy{info: info, ready: c.clock.Now().Add(coldMinAge), checked: true})
	return nil
}

// Health counts the indexed files by how many durable copies they have.
// Two machines that keep a file for the queue count as its second copy.
func (c *ColdTier) Health() contract.FileCopiesHealth {
	l := &c.copies
	l.mu.Lock()
	out := contract.FileCopiesHealth{State: l.state, Reason: l.reason, LastCopied: l.lastCopied}
	var single []fileCopies
	counts := contract.FileCopyCounts{Files: len(l.files), Unindexed: len(l.unindexed)}
	for _, f := range l.files {
		if f.bad {
			counts.Unreadable++
		}
		if !f.hotGood() || !f.coldGood() {
			single = append(single, *f)
		}
	}
	scanned := l.scanned
	l.mu.Unlock()
	if !scanned {
		if out.State == "" {
			out.State = "starting"
		}
		return out
	}
	for _, f := range single {
		var kept bool
		if f.file.wheel == "" {
			kept, _ = c.hot.index.elsewhere(f.file.SHA256, f.file.SizeBytes)
		}
		if kept && (f.hotGood() || f.coldGood()) {
			continue
		}
		switch {
		case f.cold != nil && !f.cold.checked:
			counts.Unchecked++
		case f.hotGood():
			counts.QueueDiskOnly++
			counts.QueueDiskOnlyBytes += f.file.SizeBytes
		case f.coldGood():
			counts.NASOnly++
		case kept:
			counts.WorkerOnly++
		default:
			counts.NoCopy++
		}
	}
	counts.OneCopy = counts.QueueDiskOnly + counts.NASOnly + counts.Unchecked + counts.WorkerOnly
	out.Counts = &counts
	return out
}

// turn makes background copying and checking work at most half the time:
// after each MiB it rests as long as its reads and writes took, writeback
// included. A busy disk or share makes them slower and so the rests longer.
// Time spent waiting for the configured rate counts as rest.
type turn struct {
	ctx     context.Context
	clock   contract.Clock
	rests   func() bool  // false while uploads wait for the room this makes
	between func() error // other work to let in after each MiB
	src     *os.File     // read through the page cache, when set
	start   time.Time
	busy    time.Duration
	bytes   int64
	read    int64
	restore func()
}

func newTurn(ctx context.Context, clock contract.Clock, src *os.File, rests func() bool) *turn {
	return &turn{ctx: ctx, clock: clock, rests: rests, src: src, start: clock.Now(), restore: localfs.BackgroundIO()}
}

func (t *turn) end() { t.restore() }

type turnReader struct {
	*turn
	r io.Reader
}

type turnWriter struct {
	*turn
	w io.Writer
}

func (t *turn) reader(r io.Reader) io.Reader { return turnReader{t, r} }
func (t *turn) writer(w io.Writer) io.Writer { return turnWriter{t, w} }

func (t turnReader) Read(p []byte) (n int, err error) {
	t.work(func() { n, err = t.r.Read(p) })
	return n, err
}

func (t turnWriter) Write(p []byte) (n int, err error) {
	t.work(func() { n, err = t.w.Write(p) })
	t.bytes += int64(n)
	if err != nil || t.bytes < mib {
		return n, err
	}
	return n, t.rest()
}

func (t *turn) work(do func()) {
	at := t.clock.Now()
	do()
	t.busy += t.clock.Now().Sub(at)
}

func (t *turn) rest() error {
	if t.src != nil {
		// A backlog must not push working files out of the page cache.
		dropCached(t.src, t.read, t.bytes)
	}
	t.read += t.bytes
	if rest := 2*t.busy - t.clock.Now().Sub(t.start); rest > 0 && t.rests() {
		select {
		case <-t.ctx.Done():
			return t.ctx.Err()
		case <-t.clock.After(rest):
		}
	}
	if t.between != nil {
		if err := t.between(); err != nil {
			return err
		}
	}
	t.start, t.busy, t.bytes = t.clock.Now(), 0, 0
	return nil
}
