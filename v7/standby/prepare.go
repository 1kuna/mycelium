package standby

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log"
	"maps"
	"os"
	"slices"
	"time"

	"github.com/hashicorp/raft"

	"mycelium/v7/localfs"
	"mycelium/v7/store"
)

// A slow disk took 132-191 seconds to write 1.9 GB. Coalesce hot pages
// until there's about a second of repairs at the slower of those rates.
const repairBytes = 10_000_000

// A prepared file is disposable. Only the preparation goroutine writes
// it until takePrepared has stopped that goroutine. Apply records changes
// under pageFile.mu, but never waits for the second disk write.
type prepared struct {
	f       *os.File
	stop    context.CancelFunc
	done    chan struct{}
	refresh chan struct{}
	dirty   map[uint32]bool
	state   string
	written uint64
	// Read back after sync. Only valid on this open file, until the next write.
	checked os.FileInfo
	sums    []uint32
}

func (p *pageFile) changed(s store.Pages) {
	w := p.prep
	if w == nil || w.dirty == nil {
		return
	}
	for _, no := range s.No {
		w.dirty[no] = true
	}
	if len(w.dirty)*p.pageSize >= repairBytes {
		select {
		case w.refresh <- struct{}{}:
		default:
		}
	}
}

func (p *pageFile) takePrepared() *prepared {
	p.mu.Lock()
	w := p.prep
	p.prep = nil
	p.noPrep = true
	p.mu.Unlock()
	if w == nil {
		return nil
	}
	w.stop()
	<-w.done
	if w.f == nil {
		return nil
	}
	return w
}

func (p *pageFile) preparation() (string, uint64) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if w := p.prep; w != nil {
		return w.state, w.written
	}
	return "preparing", 0
}

func (n *Node) prepare(ctx context.Context) {
	defer localfs.BackgroundIO()()
	p := n.file
	for {
		select {
		case <-ctx.Done():
			return
		case <-time.After(ReportEvery):
		}
		if _, id := n.Raft.LeaderWithID(); id == "" || n.Raft.State() != raft.Follower || !p.proven() {
			continue
		}
		p.mu.Lock()
		if p.noPrep || p.leads != 0 {
			p.mu.Unlock()
			return
		}
		from, pageSize, size := p.f.Name(), p.pageSize, uint64(len(p.sums))*uint64(p.pageSize)
		run, cancel := context.WithCancel(ctx)
		w := &prepared{stop: cancel, done: make(chan struct{}), refresh: make(chan struct{}, 1), dirty: map[uint32]bool{}, state: "preparing"}
		p.prep = w
		p.mu.Unlock()
		err := w.fill(run, p, from, pageSize, size)
		cancel()
		if err != nil && w.f != nil {
			w.f.Close()
			os.Remove(w.f.Name())
			w.f = nil
		}
		p.mu.Lock()
		if err != nil {
			w.state = "unavailable"
			if errors.Is(err, errRoom) {
				w.state = "no room"
			}
		}
		w.dirty = nil
		p.mu.Unlock()
		close(w.done)
		if err != nil && !errors.Is(err, errRoom) {
			log.Printf("standby: preparing the working database: %v", err)
		}
		return
	}
}

var errRoom = errors.New("no room to prepare the working database")

func (w *prepared) fill(ctx context.Context, p *pageFile, from string, pageSize int, size uint64) error {
	path, err := p.queue.NewRun()
	if err != nil {
		return err
	}
	// A clone at election costs no full rewrite. Avoid paying for two
	// sets of changed pages on a copy-on-write filesystem.
	if localfs.Clone(from, path) == nil {
		if err := os.Remove(path); err != nil {
			return err
		}
		p.mu.Lock()
		w.state = "ready"
		p.mu.Unlock()
		return nil
	}
	if !roomToGrow(p.queue.Dir(), size) {
		return errRoom
	}
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0)
	if err != nil {
		return err
	}
	w.f = f
	// The same checked, paced walk used for a standby's daily proof.
	err = p.copyTo(f, func(start time.Time, n int) error {
		p.mu.Lock()
		w.written += uint64(n)
		total := w.written
		p.mu.Unlock()
		if total%syncEvery == 0 {
			if err := f.Sync(); err != nil {
				return err
			}
		}
		if !roomToGrow(p.queue.Dir(), chunk) {
			return errRoom
		}
		return store.Yield(ctx, start, int64(n))
	})
	if errors.Is(err, context.Canceled) {
		return nil
	}
	if err != nil {
		return err
	}
	if err := w.check(ctx, pageSize, nil); err != nil {
		return err
	}
	buf := make([]byte, pageSize)
	for {
		p.mu.Lock()
		if len(w.dirty)*pageSize < repairBytes {
			w.state = "ready"
		}
		p.mu.Unlock()
		select {
		case <-ctx.Done():
			return nil
		case <-w.refresh:
		}
		p.mu.Lock()
		changes := w.dirty
		w.dirty = map[uint32]bool{}
		w.state = "preparing"
		p.mu.Unlock()
		start := time.Now()
		batch := 0
		changed := slices.Sorted(maps.Keys(changes))
		info, err := f.Stat()
		if err != nil {
			return err
		}
		if !w.unchanged(info) {
			return errors.New("the prepared database changed outside replication")
		}
		w.checked = nil
		for _, no := range changed {
			if ctx.Err() != nil {
				return nil
			}
			data, err := p.read(nil, int(no)-1, buf, nil)
			if errors.Is(err, io.EOF) {
				continue
			}
			if err != nil {
				return err
			}
			if batch == 0 && !roomToGrow(p.queue.Dir(), chunk) {
				return errRoom
			}
			if _, err = f.WriteAt(data, int64(no-1)*int64(pageSize)); err != nil {
				return err
			}
			batch += len(data)
			p.mu.Lock()
			w.written += uint64(len(data))
			p.mu.Unlock()
			if batch >= chunk {
				if store.Yield(ctx, start, int64(batch)) != nil {
					return nil
				}
				batch, start = 0, time.Now()
			}
		}
		if err := w.check(ctx, pageSize, changed); err != nil {
			return err
		}
	}
}

// check records what reached the file, not what we meant to write. The
// file is private (mode 000), has a unique name, and is never reopened.
// On the initial pass read back every page. Later, refresh just the pages
// written since the last check. A cancelled pass has no valid stamp.
func (w *prepared) check(ctx context.Context, size int, changed []uint32) error {
	if err := w.f.Sync(); err != nil {
		return err
	}
	info, err := w.f.Stat()
	if err != nil {
		return err
	}
	pages := int(info.Size() / int64(size))
	if changed != nil && pages > len(w.sums) {
		// Sparse extension can leave holes among the pages just written.
		for i := len(w.sums); i < pages; i++ {
			changed = append(changed, uint32(i+1))
		}
		slices.Sort(changed)
		changed = slices.Compact(changed)
	}
	if pages > len(w.sums) {
		w.sums = append(w.sums, make([]uint32, pages-len(w.sums))...)
	}
	buf := make([]byte, chunk)
	for i := 0; ; {
		if ctx.Err() != nil {
			return nil
		}
		first, n := i, min(pages-i, len(buf)/size)
		if changed != nil {
			if i >= len(changed) {
				break
			}
			first, n = int(changed[i])-1, 1
			if first >= pages {
				break
			}
		}
		if n <= 0 {
			break
		}
		if _, err := w.f.ReadAt(buf[:n*size], int64(first)*int64(size)); err != nil {
			return err
		}
		for j := range n {
			w.sums[first+j] = pageSum(buf[j*size : (j+1)*size])
		}
		i += n
	}
	w.checked = info
	return nil
}

func (w *prepared) unchanged(info os.FileInfo) bool {
	return w.checked != nil && os.SameFile(w.checked, info) && info.Size() == w.checked.Size() && info.ModTime().Equal(w.checked.ModTime()) && info.Mode().Perm() == 0
}

// Compare the checksums of the synced working file with the log's current
// checksum for every page. Repair differences from checked source pages.
// A partial or externally modified file requires the full comparison.
func (p *pageFile) repair(w *prepared, gotOn func()) error {
	f := w.f
	info, err := f.Stat()
	if err != nil {
		return err
	}
	named, err := os.Lstat(f.Name())
	if err != nil || !os.SameFile(info, named) {
		return errors.New("the prepared database was replaced")
	}
	if w.unchanged(info) {
		p.mu.Lock()
		sums := slices.Clone(p.sums)
		p.mu.Unlock()
		page := make([]byte, p.pageSize)
		for i, sum := range sums {
			if i < len(w.sums) && w.sums[i] == sum {
				continue
			}
			data, err := p.read(nil, i, page, nil)
			if err != nil {
				return err
			}
			if _, err = f.WriteAt(data, int64(i)*int64(p.pageSize)); err != nil {
				return err
			}
			gotOn()
		}
		return f.Truncate(int64(len(sums)) * int64(p.pageSize))
	}
	buf, old := make([]byte, chunk), make([]byte, chunk)
	for first := 0; ; {
		data, err := p.read(nil, first, buf, nil)
		offset := int64(first) * int64(p.pageSize)
		if errors.Is(err, io.EOF) {
			return f.Truncate(offset)
		}
		if err != nil {
			return err
		}
		n, err := f.ReadAt(old[:len(data)], offset)
		if err != nil && !errors.Is(err, io.EOF) {
			return err
		}
		if !bytes.Equal(data, old[:n]) {
			for i := 0; i < len(data); {
				end := i + p.pageSize
				if end <= n && bytes.Equal(old[i:end], data[i:end]) {
					i = end
					continue
				}
				if end > n {
					end = len(data)
				}
				if _, err = f.WriteAt(data[i:end], offset+int64(i)); err != nil {
					return err
				}
				i = end
			}
		}
		first += len(data) / p.pageSize
		gotOn()
	}
}
