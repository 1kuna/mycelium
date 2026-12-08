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
	Key          string          `json:"key,omitempty"`
	Model        *ModelSnapshot  `json:"model,omitempty"`
	Aliases      []ModelSnapshot `json:"aliases,omitempty"`
	UnknownModel bool            `json:"unknown_model,omitempty"`
}

// Referenced names work holding the entry now; Need is who needs it next
// ("production", "queued" or empty), which only orders eviction.
type cacheReferenceResponse struct {
	Referenced bool     `json:"referenced"`
	JobIDs     []string `json:"job_ids"`
	Need       string   `json:"need,omitempty"`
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
		if (FileRef{SHA256: request.Key}).Validate() != nil {
			respond(w, nil, errors.New("invalid cache key"))
			return
		}
		models := request.Aliases
		if request.Model != nil {
			models = append(models, *request.Model)
		}
		respond(w, a.Queue.cacheEntryUse(r.Context(), "", func(j *Job) bool { return jobReferencesCacheEntry(j, request, models) }, nil), r.Context().Err())
	})
	mux.HandleFunc("GET /api/environments/{key}/reference", func(w http.ResponseWriter, r *http.Request) {
		key := r.PathValue("key")
		if (FileRef{SHA256: key}).Validate() != nil {
			respond(w, nil, errors.New("invalid environment key"))
			return
		}
		respond(w, a.Queue.environmentUse(r.Context(), key), r.Context().Err())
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
	if status.Error != "" || err != nil || volume != diskVolumeID(host, disk.Volume) {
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

// cacheEntryUse is the one answer to "may this rebuildable entry go?" for
// every worker cache. Work holding the entry now refuses its eviction: an
// attempt in custody (running, stopping or not yet released), a host release
// or a preparation plan for the job, or a plan preparing this exact
// environment. Everything else only ranks it: queued work needs it next,
// production work or a production-qualified extension most. Paused,
// superseded and finished jobs need nothing; they stage again when placed.
func (q *Queue) cacheEntryUse(ctx context.Context, environment string, names func(*Job) bool, extension func(Extension) bool) cacheReferenceResponse {
	unlock := requestReadLock(ctx, &q.mu)
	defer unlock()
	held, superseded := map[string]bool{}, map[string]bool{}
	for _, release := range q.s.HostReleases {
		held[release.Job] = true
	}
	use := cacheReferenceResponse{JobIDs: []string{}}
	for _, plan := range q.s.PreparationPlans {
		held[plan.Demand] = true
		if environment != "" && plan.Kind == "environment" && plan.Key == environment {
			use.JobIDs = append(use.JobIDs, plan.Demand)
		}
	}
	for _, job := range q.s.Jobs {
		if job.Spec.Supersedes != "" {
			superseded[job.Spec.Supersedes] = true
		}
	}
	need := diskNeedNone
	for _, job := range q.s.Jobs {
		if !names(job) {
			continue
		}
		if job.State == "running" || job.State == "stopping" || attemptReleasePending(job) || held[job.ID] {
			use.JobIDs = append(use.JobIDs, job.ID)
		} else if job.State == "queued" && !superseded[job.ID] {
			need = max(need, q.jobDiskNeed(job))
		}
	}
	if extension != nil {
		for _, e := range q.s.Extensions {
			if q.productionQualified(e) && extension(e) {
				need = diskNeedProduction
			}
		}
	}
	slices.Sort(use.JobIDs)
	use.JobIDs = slices.Compact(use.JobIDs)
	use.Referenced, use.Need = len(use.JobIDs) > 0, need.String()
	return use
}

func (q *Queue) jobDiskNeed(j *Job) diskNeed {
	if q.priorityMatch(j.Spec).Tier == "production" {
		return diskNeedProduction
	}
	return diskNeedQueued
}

// A production-qualified extension is a registered version whose work a
// project has approved machine kinds to run as production.
func (q *Queue) productionQualified(e Extension) bool {
	if q.s.ParityKinds == nil {
		return false
	}
	for _, work := range extensionWorks(e) {
		for _, works := range q.s.ParityKinds.Projects {
			if len(works[work]) > 0 {
				return true
			}
		}
	}
	return false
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
