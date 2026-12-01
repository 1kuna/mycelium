package jobfiles

import (
	"context"
	"sync"
)

// Custody coordinates queue publication and collection of a digest. The
// registry lock covers only ownership bookkeeping. New publications wait
// only when their own digest is being collected.
type Custody struct {
	mu    sync.Mutex
	items map[string]*digestCustody
}

type digestCustody struct {
	publishers int
	retiring   chan struct{}
}

func (c *Custody) Protect(ctx context.Context, digest string) (func(), error) {
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		c.mu.Lock()
		entry := c.items[digest]
		if entry == nil {
			entry = &digestCustody{}
			c.add(digest, entry)
		}
		if entry.retiring == nil {
			entry.publishers++
			c.mu.Unlock()
			return func() {
				c.mu.Lock()
				entry.publishers--
				if entry.publishers == 0 {
					delete(c.items, digest)
				}
				c.mu.Unlock()
			}, nil
		}
		done := entry.retiring
		c.mu.Unlock()
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-done:
		}
	}
}

// ProtectManifest keeps each unique digest stable through verification and commit.
func (c *Custody) ProtectManifest(ctx context.Context, files Manifest) (func(), error) {
	releases := make(map[string]func(), len(files))
	releaseAll := func() {
		for _, release := range releases {
			release()
		}
	}
	for _, ref := range files {
		if releases[ref.SHA256] != nil {
			continue
		}
		release, err := c.Protect(ctx, ref.SHA256)
		if err != nil {
			releaseAll()
			return nil, err
		}
		releases[ref.SHA256] = release
	}
	return releaseAll, nil
}

func (c *Custody) TryRetire(digest string) (release func()) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.items[digest] != nil {
		return nil
	}
	done := make(chan struct{})
	c.add(digest, &digestCustody{retiring: done})
	return func() {
		c.mu.Lock()
		delete(c.items, digest)
		close(done)
		c.mu.Unlock()
	}
}

func (c *Custody) add(digest string, entry *digestCustody) {
	if c.items == nil {
		c.items = make(map[string]*digestCustody)
	}
	c.items[digest] = entry
}
