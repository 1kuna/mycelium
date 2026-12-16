package core

import (
	"sync"

	"mycelium/v7/contract"
	"mycelium/v7/internal/paged"
	"mycelium/v7/store"
)

// liveJobs keeps each live job as a plan image reads it: expanded spec,
// manifest and compiled variants, keyed by row number and valid while the
// control record's digest holds. The spec, manifests and extensions it reads
// are immutable, and decisions copy a job before changing it, so images
// share entries as the standalone queue shares its in-memory jobs.
type liveJobs struct {
	mu      sync.Mutex
	jobs    map[int64]*liveJob
	stamp   jobStamp
	ordered []*liveJob
	index   uint64
	exts    map[string]*contract.Extension // content-addressed
}

type liveJob struct {
	digest      [32]byte
	job         *pagedJob
	variants    []contract.Variant
	refusal     *contract.APIError
	staging     []string
	mappings    []string
	extension   *contract.Extension
	inputs      plannerInputs
	renewInputs []contract.FileRef
	original    *store.Job
}

// livePass is one image's use of the cache. It keeps the entries it saw
// and, if its view is current, replaces the cache with them.
type livePass struct {
	c       *liveJobs
	index   uint64
	seen    map[int64]*liveJob
	stamp   jobStamp
	ordered []*liveJob
}

func (c *liveJobs) pass(index uint64) *livePass {
	return &livePass{c: c, index: index, seen: map[int64]*liveJob{}}
}

// Job controls live in native columns or migrated spec projections.
// A check-in can change either. Match both trees before sharing a pass,
// including the set of live rows, across committed generations.
type jobStamp struct {
	columns, specs [32]byte
	valid          bool
}

func (p *livePass) unchanged(v *paged.View) ([]*liveJob, bool, error) {
	first := store.Column(store.Jobs, 0, "data")
	first.Seq, first.Ordinal = 0, 0
	last := first
	last.Seq, last.Ordinal = ^uint64(0), ^uint64(0)
	columns, ok, err := v.RangeDigest(first, last)
	if err != nil || !ok {
		return nil, false, err
	}
	specs, ok, err := v.RangeDigest(paged.Key{Space: paged.JobSpec}, paged.Key{Space: paged.JobSpec, Owner: ^uint64(0), Seq: ^uint64(0), Ordinal: ^uint64(0)})
	if err != nil || !ok {
		return nil, false, err
	}
	p.stamp = jobStamp{columns, specs, true}
	p.c.mu.Lock()
	defer p.c.mu.Unlock()
	return p.c.ordered, p.c.stamp == p.stamp, nil
}

// Imported control rows move from JobSpec to their ordinary column on
// the first write. Both keys carry the same encoded row number.
func liveJobRow(data paged.Key) int64 {
	if data.Space == paged.JobSpec {
		data.Seq = data.Owner
	}
	return store.RowNumber(data)
}

func (p *livePass) get(row int64) *liveJob {
	p.c.mu.Lock()
	defer p.c.mu.Unlock()
	return p.c.jobs[row]
}

func (p *livePass) keep(row int64, j *liveJob) {
	p.seen[row] = j
	p.ordered = append(p.ordered, j)
}

func (p *livePass) finish() {
	p.c.mu.Lock()
	defer p.c.mu.Unlock()
	if p.index >= p.c.index {
		p.c.jobs, p.c.index = p.seen, p.index
		p.c.stamp, p.c.ordered = p.stamp, p.ordered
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
