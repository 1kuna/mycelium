package core

import (
	"sync"

	"mycelium/v7/contract"
	"mycelium/v7/internal/paged"
)

// liveJobs keeps each live job as a plan image reads it: expanded spec,
// manifest and compiled variants, keyed by its data record and valid while
// that record's digest holds. The spec, manifests and extensions it reads
// are immutable, and decisions copy a job before changing it, so images
// share entries as the standalone queue shares its in-memory jobs.
type liveJobs struct {
	mu    sync.Mutex
	jobs  map[paged.Key]*liveJob
	index uint64
	exts  map[string]*contract.Extension // content-addressed
}

type liveJob struct {
	digest   [32]byte
	job      *pagedJob
	variants []contract.Variant
	refusal  *contract.APIError
}

// livePass is one image's use of the cache. It keeps the entries it saw
// and, if its view is current, replaces the cache with them.
type livePass struct {
	c     *liveJobs
	index uint64
	seen  map[paged.Key]*liveJob
}

func (c *liveJobs) pass(index uint64) *livePass {
	return &livePass{c: c, index: index, seen: map[paged.Key]*liveJob{}}
}

func (p *livePass) get(data paged.Key, digest [32]byte) (*liveJob, bool) {
	p.c.mu.Lock()
	defer p.c.mu.Unlock()
	j, ok := p.c.jobs[data]
	if !ok || j.digest != digest {
		return nil, false
	}
	return j, true
}

func (p *livePass) keep(data paged.Key, j *liveJob) { p.seen[data] = j }

func (p *livePass) finish() {
	p.c.mu.Lock()
	defer p.c.mu.Unlock()
	if p.index >= p.c.index {
		p.c.jobs, p.c.index = p.seen, p.index
	}
}

func (p *livePass) extension(v *paged.View, digest string) (*contract.Extension, error) {
	p.c.mu.Lock()
	x, ok := p.c.exts[digest]
	p.c.mu.Unlock()
	if ok {
		return x, nil
	}
	x, err := demandExtension(v, digest)
	if err != nil {
		return nil, err
	}
	p.c.mu.Lock()
	if p.c.exts == nil {
		p.c.exts = map[string]*contract.Extension{}
	}
	p.c.exts[digest] = x
	p.c.mu.Unlock()
	return x, nil
}
