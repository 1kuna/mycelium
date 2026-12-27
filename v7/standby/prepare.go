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

func (p *pageFile) takePrepared() *os.File {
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
	return w.f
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
	buf := make([]byte, pageSize)
	for {
		if err := f.Sync(); err != nil {
			return err
		}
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
		for _, no := range slices.Sorted(maps.Keys(changes)) {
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
	}
}

// repair checks the authoritative file as usual, and compares every byte
// with the unopened run, including pages not in the hints from Apply. A
// missed refresh, short write, changed size or bad cache cannot pass.
func (p *pageFile) repair(f *os.File, gotOn func()) error {
	info, err := f.Stat()
	if err != nil {
		return err
	}
	named, err := os.Lstat(f.Name())
	if err != nil || !os.SameFile(info, named) {
		return errors.New("the prepared database was replaced")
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
