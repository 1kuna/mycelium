package myce

import (
	"errors"
	"fmt"
	"math"
	"strings"
	"sync"
	"time"
)

// One exact-attempt owner shares this with its asynchronous publication lane.
// Count verified blobs and acknowledged tus offsets once per digest.
// Never put local paths, blob digests, URLs or transport error text in reports.
type publicationProgress struct {
	mu        sync.Mutex
	sequence  uint64
	active    map[uint64]publicationOperation
	published map[string]int64
	uploads   map[string]publicationUpload
	bytes     int64
	failure   string
	workerPublicationTimings
	ready, uploadStart, uploadEnd time.Time
	accepted                      time.Time // Last upload bytes the queue accepted.
}

type publicationOperation struct {
	name  string
	since time.Time
}

type publicationUpload struct {
	size, offset, startOffset int64
	started, advanced         time.Time
}

// ResultPublication is observation, never execution-release authority.
type ResultPublication struct {
	Execution
	PublishedBytes int64                 `json:"published_bytes"`
	Upload         *ResultUploadProgress `json:"upload,omitempty"`
	Blocking       string                `json:"blocking"`
	WaitingSeconds float64               `json:"waiting_seconds"`
	LastError      string                `json:"last_error,omitempty"`
}

type ResultUploadProgress struct {
	AcceptedBytes  int64   `json:"accepted_bytes"` // Includes published blobs and partial offsets.
	IdleSeconds    float64 `json:"idle_seconds"`
	BlobETASeconds float64 `json:"blob_eta_seconds,omitempty"` // One active blob's remaining transfer, excluding verification.
}

func (r ResultPublication) String() string {
	line := fmt.Sprintf("result publication %s attempt=%d: published_bytes=%d", ShortID(r.ID), r.Attempt, r.PublishedBytes)
	if u := r.Upload; u != nil {
		line += fmt.Sprintf(" accepted_bytes=%d upload_idle=%.3fs", u.AcceptedBytes, u.IdleSeconds)
		if u.BlobETASeconds > 0 {
			line += fmt.Sprintf(" blob_eta=%.0fs", math.Ceil(u.BlobETASeconds))
		}
	}
	return line + fmt.Sprintf(" blocking=%s waiting=%.3fs last_error=%s", r.Blocking, r.WaitingSeconds, r.LastError)
}

const uploadStalled = "upload_stalled"

func safeResultPublications(reports []ResultPublication) []ResultPublication {
	out := make([]ResultPublication, 0, len(reports))
	for _, r := range reports {
		switch r.Blocking {
		case "retry", "filesystem/checkpoint_publication", "filesystem/output_spool", "filesystem/output_path", "filesystem/output_validation", "filesystem/output_manifest",
			"filesystem/storage_observation", "filesystem/failure_diagnostics",
			"POST /api/workers/log", "POST /api/workers/log-batch", "POST /api/workers/complete", "GET /api/jobs/:id", "POST /api/files/result", "POST /api/files/preflight", "POST /api/files/checkpoint", "POST /api/files/checkpoint/status",
			"HEAD /api/files/blobs/:id", "POST /api/files/uploads/", "HEAD /api/files/uploads/:id", "PATCH /api/files/uploads/:id":
		default:
			r.Blocking = "publication"
		}
		if finalizationErrors[r.LastError] == "" && r.LastError != "queue_stalled" && r.LastError != uploadStalled {
			r.LastError = ""
		}
		out = append(out, r)
	}
	return out
}

func (p *publicationProgress) begin(clock Clock, name string) func() {
	if p == nil {
		return func() {}
	}
	p.mu.Lock()
	p.sequence++
	id := p.sequence
	if p.active == nil {
		p.active = map[uint64]publicationOperation{}
	}
	p.active[id] = publicationOperation{name, clock.Now()}
	p.mu.Unlock()
	return func() {
		p.mu.Lock()
		defer p.mu.Unlock()
		if op, ok := p.active[id]; ok {
			p.recordOperation(op, clock.Now())
			delete(p.active, id)
		}
	}
}

func (p *publicationProgress) request(clock Clock, method, path string) func() {
	for _, prefix := range []string{"/api/files/blobs/", "/api/files/uploads/", "/api/jobs/"} {
		if strings.HasPrefix(path, prefix) && len(path) > len(prefix) {
			path = prefix + ":id"
			break
		}
	}
	return p.begin(clock, method+" "+path)
}

// uploadProgress is when the queue last accepted bytes of this result.
func (p *publicationProgress) uploadProgress() time.Time {
	if p == nil {
		return time.Time{}
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.accepted
}

func (p *publicationProgress) confirm(ref FileRef) {
	if p == nil {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.published == nil {
		p.published = map[string]int64{}
	}
	p.bytes += ref.SizeBytes - p.published[ref.SHA256]
	p.published[ref.SHA256] = ref.SizeBytes
	delete(p.uploads, ref.SHA256)
	p.failure = ""
}

func (p *publicationProgress) acceptOffset(ref FileRef, offset int64, now time.Time) {
	if p == nil {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if _, published := p.published[ref.SHA256]; published {
		return
	}
	u, tracked := p.uploads[ref.SHA256]
	switch {
	case !tracked || offset < u.offset:
		// A resumed prefix predates this sample. A reset session starts a new
		// throughput sample and replaces the old offset.
		u = publicationUpload{ref.SizeBytes, offset, offset, now, now}
	case offset > u.offset:
		u.offset, u.advanced = offset, now
		p.failure = ""
		p.accepted = now
	}
	if p.uploads == nil {
		p.uploads = map[string]publicationUpload{}
	}
	p.uploads[ref.SHA256] = u
}

func (p *publicationProgress) failed(err error) {
	if p == nil {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	p.failure = ""
	if err != nil {
		if errors.Is(err, errFileTransferStalled) {
			p.failure = uploadStalled
			return
		}
		var stalled *QueueStalledError
		if errors.As(err, &stalled) {
			p.failure = "queue_stalled"
			return
		}
		p.failure = runtimeDiagnostic(finalizationErrorFor("output_upload", "", err)).Finalization.Error
	}
}

func (p *publicationProgress) snapshot(j Job, now time.Time) *ResultPublication {
	if p == nil {
		return nil
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.sequence == 0 {
		return nil
	}
	var latest uint64
	for id := range p.active {
		latest = max(latest, id)
	}
	r := &ResultPublication{Execution: Execution{ID: j.ID, Attempt: j.Attempt}, PublishedBytes: p.bytes, Blocking: "retry", LastError: p.failure}
	if len(p.uploads) > 0 {
		var advanced time.Time
		r.Upload = &ResultUploadProgress{AcceptedBytes: p.bytes}
		for _, u := range p.uploads {
			r.Upload.AcceptedBytes += u.offset
			if u.advanced.After(advanced) {
				advanced = u.advanced
			}
			elapsed := now.Sub(u.started).Seconds()
			if len(p.uploads) == 1 && p.failure == "" && u.offset < u.size && u.offset > u.startOffset && elapsed > 0 {
				r.Upload.BlobETASeconds = elapsed * float64(u.size-u.offset) / float64(u.offset-u.startOffset)
			}
		}
		r.Upload.IdleSeconds = max(0, now.Sub(advanced).Seconds())
	}
	if op, ok := p.active[latest]; ok {
		r.Blocking, r.WaitingSeconds = op.name, max(0, now.Sub(op.since).Seconds())
	}
	return r
}
