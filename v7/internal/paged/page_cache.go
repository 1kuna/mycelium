package paged

import (
	"database/sql"
	"fmt"
	"sync"
)

// pageCacheBytes bounds the decoded directory pages a store keeps. A
// production directory's branches and its hot leaves fit with room.
const pageCacheBytes = 256 << 20

// pageCache keeps decoded directory pages shared by every reader of a
// store. Each lookup otherwise costs one SQL query on the single
// connection, a SHA-256 of the page and a decode per radix level. A page
// row never changes after insert. Its ID can be reused only after the row
// is deleted, and every delete drops the page or clears the cache, so a
// cached ID always names the bytes stored under it.
//
// Only reads of committed pages fill it: pinned views and read-only steps.
// Write steps consult it but never fill it, because their pages may not
// commit.
type pageCache struct {
	mu    sync.Mutex
	epoch uint64 // advances on every delete; fills begun before are stale
	pages map[int64]radixPage
	bytes int
}

func (c *pageCache) get(id int64) (radixPage, uint64, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	p, ok := c.pages[id]
	return p, c.epoch, ok
}

// put keeps a page read at epoch, unless a delete ran since.
func (c *pageCache) put(id int64, epoch uint64, p radixPage) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if epoch != c.epoch {
		return
	}
	if c.pages == nil {
		c.pages = map[int64]radixPage{}
	}
	if _, ok := c.pages[id]; ok {
		return
	}
	c.pages[id] = p
	c.bytes += p.size()
	for id, p := range c.pages {
		if c.bytes <= pageCacheBytes {
			break
		}
		delete(c.pages, id)
		c.bytes -= p.size()
	}
}

// drop forgets one page about to be deleted.
func (c *pageCache) drop(id int64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.epoch++
	if p, ok := c.pages[id]; ok {
		delete(c.pages, id)
		c.bytes -= p.size()
	}
}

// clear forgets every page around a bulk delete.
func (c *pageCache) clear() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.epoch++
	c.pages, c.bytes = nil, 0
}

// readDB is the store's connection as pinned views use it.
type readDB struct {
	*sql.DB
	pages *pageCache
}

// sharedPages is the cache this directory reads through, and whether its
// reads may fill it.
func (d directory) sharedPages() (*pageCache, bool) {
	switch db := d.db.(type) {
	case readDB:
		return db.pages, true
	case *stepTx:
		return db.shared, db.reader != nil
	}
	return nil, false
}

// spend charges a step the query a cache hit replaces, so its budget and
// step count match an uncached read.
func (s *stepTx) spend() error {
	s.operations--
	if s.operations < 0 {
		return fmt.Errorf("%w: step operations exhausted", ErrBusy)
	}
	return nil
}
