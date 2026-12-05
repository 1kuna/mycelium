package myce

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"time"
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
			pressure := a.Queue.localFileStorePressure(request.Machine, request.Session, volume)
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
		respond(w, map[string]bool{"referenced": a.Queue.cacheReferenced(r.Context(), request, r.URL.Query().Get("refetchable") == "1")}, nil)
	})
}

type workerFileStorePressure struct {
	TargetFreeBytes uint64 `json:"target_free_bytes"`
	ShortfallBytes  uint64 `json:"shortfall_bytes"`
	BlockedWrite    bool   `json:"blocked_write,omitempty"`
}

// A refused write asks a worker on the store's volume for room this long; a
// compiler pin held up relief for about 14 minutes in #1921.
const blockedFileStoreWriteWindow = 15 * time.Minute

// localFileStorePressure asks the registered worker that shares the queue
// store's volume to free cache for a write the disk floor recently refused.
func (q *Queue) localFileStorePressure(machine, session, volume string) workerFileStorePressure {
	index := q.publishedReads.Load()
	base, err := index.diskDemandBase()
	if err != nil {
		return workerFileStorePressure{}
	}
	store, host := index.capture.source.files, index.capture.source.diskHost
	m := base.Machines[machine]
	if store == nil || m == nil || m.Gone || session == "" || m.Session != session || host == "" || hostID(m) != host {
		return workerFileStorePressure{}
	}
	blocked := store.blocked.Load()
	if blocked == nil || q.clock.Now().Sub(blocked.at) > blockedFileStoreWriteWindow {
		return workerFileStorePressure{}
	}
	status := store.capacity()
	disk, err := store.diskProbe(store.root)
	if status.Error != "" || err != nil || volume != diskVolumeID(host, disk.Volume) {
		return workerFileStorePressure{}
	}
	target := addDiskBytes(addDiskBytes(status.FloorBytes, status.OpenUploadBytes), blocked.need)
	if target > disk.TotalBytes || target <= disk.FreeBytes {
		return workerFileStorePressure{}
	}
	return workerFileStorePressure{TargetFreeBytes: target, ShortfallBytes: target - disk.FreeBytes, BlockedWrite: true}
}

func (p *publishedReadIndex) diskDemandBase() (*state, error) {
	if p == nil {
		return nil, errors.New("queue read state unavailable")
	}
	record := readGet(p.root, "state")
	if record == nil {
		return nil, errors.New("queue read state unavailable")
	}
	value, err := record.decode("state")
	if err != nil {
		return nil, err
	}
	return value.(*state), nil
}

// Load the committed jobs off-lock, with the learned storage records
// worker-local placement needs.
func (p *publishedReadIndex) diskDemandQueue(ctx context.Context, base *state, clock Clock) (*Queue, error) {
	s := *base
	s.Jobs = map[string]*Job{}
	s.StorageObservations = map[string]StorageObservation{}
	var err error
	readWalk(p.root, true, func(key string, record *readRecord) {
		id, ok := strings.CutPrefix(key, "jobs/")
		if !ok || err != nil {
			return
		}
		var value any
		if value, err = record.decode(key); err == nil {
			s.Jobs[id] = value.(*Job)
		}
	})
	readWalkPrefix(p.root, "storage_observations/", func(key string, record *readRecord) {
		if err != nil {
			return
		}
		var value any
		if value, err = record.decode(key); err == nil {
			s.StorageObservations[strings.TrimPrefix(key, "storage_observations/")] = *value.(*StorageObservation)
		}
	})
	if err != nil {
		return nil, err
	}
	return &Queue{clock: clock, s: s}, ctx.Err()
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
	source, err := index.diskDemandQueue(ctx, base, q.clock)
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
	// Placement attaches claims to the legacy view in place. Keep them on
	// this projection when the demand reader uses a persisted machine.
	machine := *m
	targets := q.placementTargets(&machine)
	if m.Replacement == nil && m.Devices == nil && m.GPU != "cpu" {
		targets = append(targets, startView(&machine, nil, true))
	}
	smallest := make([]uint64, len(m.DiskVolumes))
	for _, j := range q.s.Jobs {
		if j.State != "queued" || !q.jobAllowsMachine(j, m.ID) {
			continue
		}
		for _, target := range targets {
			var candidates []*Job
			if j.Spec.childFanOut() {
				candidates = q.fanOutShapes(j, target, true)
			} else {
				candidates = extensionJobs(j, target, false)
			}
			for _, candidate := range candidates {
				if candidate.Spec.Needs.cpuOnly() != (target.GPU == "cpu") || !memorySizingTargetFits(candidate, target) {
					continue
				}
				for i, volume := range target.DiskVolumes {
					need, relevant := q.diskVolumeNeed(candidate, volume, target)
					required := addDiskBytes(volume.placementFloor(), need)
					if relevant && need > 0 && required <= volume.TotalBytes &&
						required > volume.FreeBytes && (smallest[i] == 0 || need < smallest[i]) {
						smallest[i] = need
					}
				}
			}
		}
	}
	var out []workerDiskDemand
	for i, need := range smallest {
		if need > 0 {
			out = append(out, workerDiskDemand{Roots: m.DiskVolumes[i].Roots, Bytes: need})
		}
	}
	return out
}

func (q *Queue) cacheReferenced(ctx context.Context, r cacheReferenceRequest, independentSnapshot bool) bool {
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
			for name, model := range job.Spec.ModelSnapshots {
				expected := job.ResolvedModelSnapshots[name]
				sameRevision := model.Repo == r.Model.Repo && model.Revision == r.Model.Revision
				if !sameRevision && expected != r.Key {
					continue
				}
				// Pending attempts, preparation and host releases retain custody.
				// A preexisting checkpoint without a recorded manifest may still
				// need the original cache entry to recover its exact identity.
				idle := (job.State == "queued" || job.State == "paused") &&
					!held[job.ID] && !attemptReleasePending(job) && !checkpointMirrorsPending(job)
				exactResume := !job.Spec.Resumable || job.Attempt == 0 || sha256Name.MatchString(expected)
				// Hub provenance proves the declaration used to fetch this key.
				// Another declaration can reuse the bytes by key without its Hub
				// resolution producing the same manifest.
				sameSource := expected != r.Key || snapshotIdentity(model) == snapshotIdentity(*r.Model)
				if !independentSnapshot || !idle || !exactResume || !sameSource {
					return true
				}
			}
		}
	}
	return false
}

func (c *SharedInputCache) queueReferenced(ctx context.Context, key string, recovery *sharedRecoverySource) (bool, error) {
	request := cacheReferenceRequest{Key: key}
	path := "/api/workers/cache-reference"
	if recovery != nil {
		request.Model = recovery.Model
		if recovery.Hub && recovery.Model != nil && len(recovery.Input.Manifest) != 0 && recovery.Model.matchesFiles(recovery.Input.Manifest) {
			// The previous queue ignores this query and retains its original
			// reference check. The request body is identical on both releases.
			path += "?refetchable=1"
		}
	}
	var state struct {
		Referenced *bool `json:"referenced"`
	}
	if err := c.Client.Call(ctx, "POST", path, request, &state); err != nil {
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
	view.visitFileReferences(func(ref FileRef, flags fileReferenceFlags, _ FileKeepingReference) {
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
