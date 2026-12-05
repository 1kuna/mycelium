package myce

import (
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
)

const (
	reclaimLocalUse    = "local_use"
	reclaimLocalBuild  = "local_build"
	reclaimPin         = "durable_pin"
	reclaimReferenced  = "queue_reference"
	reclaimQueueError  = "queue_reference_unavailable"
	reclaimChanged     = "entry_changed"
	reclaimError       = "reclaim_error"
	reclaimExamples    = 12
	cacheReclaimHeader = "X-Myce-Cache-Reclaim"
)

type cacheReclaimBlock string

func (b cacheReclaimBlock) Error() string { return string(b) }

var cacheReclaimReasons = []string{
	reclaimLocalUse, reclaimLocalBuild, reclaimPin, reclaimReferenced,
	reclaimQueueError, reclaimChanged, reclaimError,
}

type cacheReclaimJobs []string

func (jobs cacheReclaimJobs) Error() string { return strings.Join(jobs, ",") }

var cacheReclaimJobID = regexp.MustCompile(`^(?:[0-9a-f]{32}|sim-[0-9]{12})$`)

type CacheReclaimCount struct {
	Entries uint64 `json:"entries"`
	Bytes   uint64 `json:"bytes"`
}

type CacheReclaimEntry struct {
	Key    string   `json:"key"`
	Reason string   `json:"reason"`
	Bytes  uint64   `json:"bytes"`
	Error  string   `json:"error,omitempty"`
	JobIDs []string `json:"job_ids,omitempty"`
}

// CacheReclaimEvidence totals the allocated bytes considered by this admission
// pass. Per-entry allocation is an estimate when entries share inodes.
type CacheReclaimEvidence struct {
	ConsideredBytes uint64                       `json:"considered_bytes"`
	ReclaimedBytes  uint64                       `json:"reclaimed_bytes"`
	Skipped         map[string]CacheReclaimCount `json:"skipped,omitempty"`
	Entries         []CacheReclaimEntry          `json:"entries,omitempty"`
}

func (e *CacheReclaimEvidence) record(path string, bytes uint64, removed bool, err error) {
	e.ConsideredBytes = addDiskBytes(e.ConsideredBytes, bytes)
	if removed && err == nil {
		e.ReclaimedBytes = addDiskBytes(e.ReclaimedBytes, bytes)
		return
	}
	reason, code := reclaimChanged, ""
	var block cacheReclaimBlock
	if errors.As(err, &block) {
		reason = string(block)
	} else if err != nil {
		reason, code = reclaimError, stagingErrorName(err)
	}
	if e.Skipped == nil {
		e.Skipped = map[string]CacheReclaimCount{}
	}
	count := e.Skipped[reason]
	count.Entries++
	count.Bytes = addDiskBytes(count.Bytes, bytes)
	e.Skipped[reason] = count
	var jobs cacheReclaimJobs
	errors.As(err, &jobs)
	e.Entries = append(e.Entries, CacheReclaimEntry{Key: filepath.Base(path), Reason: reason, Bytes: bytes, Error: code, JobIDs: jobs})
}

func (e *CacheReclaimEvidence) String() string {
	var text strings.Builder
	fmt.Fprintf(&text, " reclaim_considered_bytes=%d reclaim_reclaimed_bytes=%d", e.ConsideredBytes, e.ReclaimedBytes)
	var skipped uint64
	for _, reason := range slices.Sorted(maps.Keys(e.Skipped)) {
		count := e.Skipped[reason]
		fmt.Fprintf(&text, " %s=%d_bytes/%d_entries", reason, count.Bytes, count.Entries)
		skipped = addDiskBytes(skipped, count.Entries)
	}
	for _, entry := range e.Entries {
		fmt.Fprintf(&text, " %s=%s(%d_bytes)", entry.Key, entry.Reason, entry.Bytes)
		if len(entry.JobIDs) != 0 {
			fmt.Fprintf(&text, "[jobs=%s]", strings.Join(entry.JobIDs, ","))
		}
		if entry.Error != "" {
			fmt.Fprintf(&text, "[%s]", entry.Error)
		}
	}
	if skipped > uint64(len(e.Entries)) {
		fmt.Fprintf(&text, " reclaim_entries_omitted=%d", skipped-uint64(len(e.Entries)))
	}
	return text.String()
}

func safeCacheReclaim(e *CacheReclaimEvidence) *CacheReclaimEvidence {
	if e == nil {
		return nil
	}
	out := &CacheReclaimEvidence{ConsideredBytes: e.ConsideredBytes, ReclaimedBytes: min(e.ReclaimedBytes, e.ConsideredBytes)}
	for _, reason := range cacheReclaimReasons {
		if count, ok := e.Skipped[reason]; ok {
			if out.Skipped == nil {
				out.Skipped = map[string]CacheReclaimCount{}
			}
			out.Skipped[reason] = count
		}
	}
	// Bound the completion header and retained status. The local refusal
	// includes every blocker.
	for _, entry := range e.Entries[:min(len(e.Entries), reclaimExamples)] {
		key := strings.TrimSuffix(entry.Key, ".partial")
		if !sha256Name.MatchString(key) || !slices.Contains(cacheReclaimReasons, entry.Reason) {
			continue
		}
		if !slices.Contains(stagingErrors, entry.Error) {
			entry.Error = ""
		}
		jobs := entry.JobIDs
		entry.JobIDs = nil
		for _, job := range jobs {
			if cacheReclaimJobID.MatchString(job) {
				// Keep a named blocker per sampled entry within the header budget.
				entry.JobIDs = []string{job}
				break
			}
		}
		out.Entries = append(out.Entries, entry)
	}
	return out
}

// Completion evidence travels next to the strict result body so the previous
// release's queue can still settle the attempt with the existing staging cause.
func cacheReclaimCompletion(result Result) (Result, []byte) {
	cause := result.ExecutionCause
	if cause == nil || cause.Staging == nil || cause.Staging.Reclaim == nil {
		return result, nil
	}
	data, _ := json.Marshal(safeCacheReclaim(cause.Staging.Reclaim))
	detail, execution := *cause.Staging, *cause
	detail.Reclaim, execution.Staging = nil, &detail
	result.ExecutionCause = &execution
	return result, data
}

func attachCacheReclaimCompletion(result *Result, value string) {
	if len(value) == 0 || len(value) > 4096 || result.ExecutionCause == nil || result.ExecutionCause.Staging == nil {
		return
	}
	var evidence CacheReclaimEvidence
	if json.Unmarshal([]byte(value), &evidence) == nil {
		result.ExecutionCause.Staging.Reclaim = safeCacheReclaim(&evidence)
	}
}
