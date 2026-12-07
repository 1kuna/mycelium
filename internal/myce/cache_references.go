package myce

import (
	"context"
	"errors"
	"net/http"
	"slices"
	"strings"
	"time"
)

type cacheReferenceRequest struct {
	FileSHA      string          `json:"file_sha256,omitempty"`
	Key          string          `json:"key,omitempty"`
	Model        *ModelSnapshot  `json:"model,omitempty"`
	Aliases      []ModelSnapshot `json:"aliases,omitempty"`
	UnknownModel bool            `json:"unknown_model,omitempty"`
}

type cacheReferenceResponse struct {
	Referenced bool     `json:"referenced"`
	JobIDs     []string `json:"job_ids"`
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
			if request.Key != "" || request.Model != nil || len(request.Aliases) != 0 || request.UnknownModel || (FileRef{SHA256: request.FileSHA}).Validate() != nil {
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
		jobs := a.Queue.cacheReferencingJobs(r.Context(), request)
		respond(w, cacheReferenceResponse{Referenced: len(jobs) > 0, JobIDs: jobs}, r.Context().Err())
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
// store's volume to free cache for a write recently refused for disk headroom.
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
	if status.Error != "" || blocked.headroom > status.quotaFree || err != nil || volume != diskVolumeID(host, disk.Volume) {
		return workerFileStorePressure{}
	}
	target := addDiskBytes(addDiskBytes(status.FloorBytes, status.OpenUploadBytes), blocked.headroom)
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

// cacheReferencingJobs names the jobs whose work holds a cache entry: an
// attempt in custody (running, stopping or not yet released) or a host
// release or preparation plan for the job. Queued and paused work stages its
// inputs again when it is placed, so it keeps no room from work starting now.
func (q *Queue) cacheReferencingJobs(ctx context.Context, r cacheReferenceRequest) []string {
	unlock := requestReadLock(ctx, &q.mu)
	defer unlock()
	held := map[string]bool{}
	for _, release := range q.s.HostReleases {
		held[release.Job] = true
	}
	for _, plan := range q.s.PreparationPlans {
		held[plan.Demand] = true
	}
	models := r.Aliases
	if r.Model != nil {
		models = append(models, *r.Model)
	}
	jobs := []string{}
	for _, job := range q.s.Jobs {
		inCustody := job.State == "running" || job.State == "stopping" || attemptReleasePending(job)
		if (inCustody || held[job.ID]) && jobReferencesCacheEntry(job, r, models) {
			jobs = append(jobs, job.ID)
		}
	}
	slices.Sort(jobs)
	return jobs
}

func jobReferencesCacheEntry(job *Job, r cacheReferenceRequest, models []ModelSnapshot) bool {
	for _, input := range job.Spec.SharedInputs {
		if input.key() == r.Key {
			return true
		}
	}
	for name, model := range job.Spec.ModelSnapshots {
		if resolved := job.ResolvedModelSnapshots[name]; resolved != "" {
			if resolved == r.Key {
				return true
			}
			continue
		}
		if r.UnknownModel {
			return true
		}
		for _, cached := range models {
			if model.Repo == cached.Repo && model.Revision == cached.Revision {
				return true
			}
		}
	}
	return false
}

func (q *Queue) workerFileCacheReferenced(ctx context.Context, hash string) (bool, error) {
	index := q.publishedReads.Load()
	if index == nil {
		return false, errors.New("file cache references unavailable")
	}
	generation := index.capture.generation
	var referenced bool
	err := q.usageReader.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM file_references WHERE sha256=? AND kept=1)", hash).Scan(&referenced)
	if err != nil || referenced {
		return referenced, err
	}
	// The table read is outside q.mu. Fence an unreferenced verdict against
	// commits and wait for any in-progress mutation to settle.
	unlock := requestReadLock(ctx, &q.mu)
	defer unlock()
	if q.publishedReads.Load().capture.generation != generation {
		return false, &HTTPError{Status: http.StatusConflict, Code: "file_cache_references_changed", Message: "file cache references changed during the check"}
	}
	return q.catalogKeeps(hash), ctx.Err()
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
