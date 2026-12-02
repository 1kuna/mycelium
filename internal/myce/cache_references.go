package myce

import (
	"context"
	"errors"
	"net/http"
)

type cacheReferenceRequest struct {
	FileSHA string         `json:"file_sha256,omitempty"`
	Key     string         `json:"key,omitempty"`
	Model   *ModelSnapshot `json:"model,omitempty"`
}

type workerDiskDemandRequest struct {
	Machine string `json:"machine"`
	Session string `json:"session"`
}
type workerDiskDemand struct {
	Roots     []string                 `json:"roots"`
	Bytes     uint64                   `json:"bytes"`
	FileStore *workerFileStorePressure `json:"file_store,omitempty"`
}

func (a API) registerCacheReferences(mux *requestMux) {
	a.registerSharedInputRecovery(mux)
	mux.HandleFunc("POST /api/workers/disk-demand", func(w http.ResponseWriter, r *http.Request) {
		var request workerDiskDemandRequest
		if !decode(w, r, &request) {
			return
		}
		demands := a.Queue.workerDiskDemand(r.Context(), request)
		if volume := r.URL.Query().Get("compiler_volume"); volume != "" {
			pressure := a.Queue.localFileStorePressure(r.Context(), request.Machine, request.Session, volume)
			if pressure.ShortfallBytes > 0 {
				demands = append(demands, workerDiskDemand{FileStore: &pressure})
			}
		}
		respond(w, demands, nil)
	})
	mux.HandleFunc("POST /api/workers/cache-reference", func(w http.ResponseWriter, r *http.Request) {
		var request cacheReferenceRequest
		if !decode(w, r, &request) {
			return
		}
		if request.FileSHA != "" {
			if request.Key != "" || request.Model != nil || (FileRef{SHA256: request.FileSHA}).Validate() != nil {
				respond(w, nil, errors.New("invalid file cache reference"))
				return
			}
			referenced, err := a.Queue.workerFileCacheReferenced(r.Context(), request.FileSHA)
			respond(w, map[string]bool{"referenced": referenced}, err)
			return
		}
		if (FileRef{SHA256: request.Key}).Validate() != nil {
			respond(w, nil, errors.New("invalid cache key"))
			return
		}
		respond(w, map[string]bool{"referenced": a.Queue.cacheReferenced(r.Context(), request)}, nil)
	})
}

// Read only the existing queue manifests/capacity hints. This does not grant
// placement, release unique data or inspect worker files under the mutex.
func (q *Queue) workerDiskDemand(ctx context.Context, request workerDiskDemandRequest) []workerDiskDemand {
	index := q.publishedReads.Load()
	base, err := index.diskDemandBase()
	if err != nil {
		return nil
	}
	m := base.Machines[request.Machine]
	if m == nil || m.Gone || request.Session == "" || m.Session != request.Session || len(m.DiskVolumes) == 0 {
		return nil
	}
	source, err := index.diskDemandQueue(ctx, base, q.clock, true)
	if err != nil {
		return nil
	}
	out := source.pendingDiskDemand(m)
	latest := q.publishedReads.Load()
	if latest.capture.generation != index.capture.generation || ctx.Err() != nil {
		return nil
	}
	return out
}

func (q *Queue) pendingDiskDemand(m *Machine) []workerDiskDemand {
	var out []workerDiskDemand
	for _, volume := range m.DiskVolumes {
		floor := diskFreeFloor(volume.TotalBytes)
		if volume.TotalBytes <= floor {
			continue
		}
		var smallest uint64
		for _, j := range q.s.Jobs {
			if j.State != "queued" || !q.jobAllowsMachine(j, m.ID) || !jobTargetMatches(j, m) || !deviceAllowed(j, m) {
				continue
			}
			need, relevant := q.diskVolumeNeed(j, volume, m)
			if relevant && need > 0 && need <= volume.TotalBytes-floor && (volume.FreeBytes < floor || need > volume.FreeBytes-floor) && (smallest == 0 || need < smallest) {
				smallest = need
			}
		}
		if smallest > 0 {
			out = append(out, workerDiskDemand{Roots: volume.Roots, Bytes: smallest})
		}
	}
	return out
}

func (q *Queue) cacheReferenced(ctx context.Context, r cacheReferenceRequest) bool {
	unlock := requestReadLock(ctx, &q.mu)
	defer unlock()
	held := map[string]bool{}
	for _, release := range q.s.HostReleases {
		held[release.Job] = true
	}
	for _, plan := range q.s.PreparationPlans {
		held[plan.Demand] = true
	}
	for _, job := range q.s.Jobs {
		if !mutableJob(job) && !held[job.ID] {
			continue
		}
		for _, input := range job.Spec.SharedInputs {
			if input.key() == r.Key {
				return true
			}
		}
		if r.Model != nil {
			for _, model := range job.Spec.ModelSnapshots {
				if model.Repo == r.Model.Repo && model.Revision == r.Model.Revision {
					return true
				}
			}
		}
	}
	return false
}

func (c *SharedInputCache) queueReferenced(ctx context.Context, key string, recovery *sharedRecoverySource) (bool, error) {
	request := cacheReferenceRequest{Key: key}
	if recovery != nil {
		request.Model = recovery.Model
	}
	var state struct {
		Referenced *bool `json:"referenced"`
	}
	if err := c.Client.Call(ctx, "POST", "/api/workers/cache-reference", request, &state); err != nil {
		return false, err
	}
	if state.Referenced == nil {
		return false, errors.New("shared input references unavailable")
	}
	return *state.Referenced, nil
}

func (q *Queue) workerFileCacheReferenced(ctx context.Context, hash string) (bool, error) {
	index := q.publishedReads.Load()
	if index == nil {
		return false, errors.New("file cache references unavailable")
	}
	capture := index.capture
	state, _, err := capture.generation.inputs(ctx)
	if err != nil {
		return false, err
	}
	view := Queue{
		s: state, environments: *capture.environments,
		clock: observationClock{q.clock.Now()}, fileRetention: capture.source.fileRetention,
	}
	var referenced bool
	view.visitFileReferences(false, nil, func(ref FileRef, flags fileReferenceFlags, _ FileKeepingReference) {
		referenced = referenced || ref.SHA256 == hash && flags&fileKept != 0
	})
	if referenced {
		return true, nil
	}
	// The manifest walk is outside q.mu. Fence an unreferenced verdict
	// against commits and wait for any in-progress mutation to settle.
	unlock := requestReadLock(ctx, &q.mu)
	defer unlock()
	if q.publishedReads.Load().capture.generation != capture.generation {
		return false, &HTTPError{Status: http.StatusConflict, Code: "file_cache_references_changed", Message: "file cache references changed during the check"}
	}
	return false, ctx.Err()
}

func (c Client) fileCacheReferenced(ctx context.Context, hash string) (bool, error) {
	var state struct {
		Referenced *bool `json:"referenced"`
	}
	if err := c.Call(ctx, "POST", "/api/workers/cache-reference", cacheReferenceRequest{FileSHA: hash}, &state); err != nil {
		return false, err
	}
	if state.Referenced == nil {
		return false, errors.New("file cache references unavailable")
	}
	return *state.Referenced, nil
}
