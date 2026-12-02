package myce

import (
	"context"
	"fmt"
	"slices"
	"strings"
)

// Legacy upload/publication pressure remains useful even while native storage
// protection is parked. These diagnostics never resize or yield commitments.
func (q *Queue) storagePressureReason(j *Job, status FileStoreStatus, need uint64) string {
	wait := ""
	if q.fileCollectionDeferred {
		wait = "; publication_fence_wait: collection deferred"
	}
	if status.Error != "" {
		return "file_store_capacity: capacity observation unavailable; retry after storage verification" + wait
	}
	var holders []string
	q.collectFileReferences(false, nil, func(_ FileRef, ref FileKeepingReference) {
		holder := ref.Kind
		if ref.JobID != "" {
			holder += "/" + ref.JobID
		}
		holders = append(holders, holder)
	})
	if status.UsedBytes > 0 {
		holders = append(holders, "stored payloads (including protected or unmarked imports)")
	}
	slices.Sort(holders)
	holders = slices.Compact(holders)
	return fmt.Sprintf("file_store_capacity: need=%d bytes free=%d bytes deficit=%d bytes stored=%d bytes holders=%s; wait for retention or add capacity%s", need, status.FreeBytes, need-min(need, status.FreeBytes), status.UsedBytes, strings.Join(holders, ","), wait)
}

func (q *Queue) storageWriteDemand(ctx context.Context) *Job {
	if j, err := q.fileStoreAttemptJob(ctx, true); err == nil && j != nil {
		return j
	}
	if hint, ok := ctx.Value(fileStoreSubmissionKey{}).(Spec); ok {
		class := q.s.Policies[hint.Project].DefaultCallPriority
		if class == "" {
			class = "experiment"
		}
		return &Job{Spec: Spec{Project: hint.Project, Class: class}}
	}
	return nil
}

func (q *Queue) recordStorageWritePressure(ctx context.Context, status FileStoreStatus, projected map[string]storedPayload, files FileManifest, growth uint64, bad bool, exclude string) {
	if lockUploadContext(ctx, q.mu.RLock, q.mu.RUnlock) != nil {
		return
	}
	demand := q.storageWriteDemand(ctx)
	production, identified, err := q.fileStoreWriteClass(ctx, files, growth)
	key := ""
	if demand != nil {
		key = "storage-write/project/" + identityHash(demand.Spec.Project)
		if demand.ID != "" {
			key = "storage-write/job/" + demand.ID
		}
	}
	active := q.s.Health.Conditions[key].Active
	q.mu.RUnlock()
	if demand == nil || err != nil || !production || !identified || !bad && !active {
		return
	}
	_ = q.updateUploadRequest(ctx, func() error {
		demand := q.storageWriteDemand(ctx)
		production, identified, err := q.fileStoreWriteClass(ctx, files, growth)
		if demand == nil || err != nil || !production || !identified {
			return nil
		}
		need := growth
		reason := q.storagePressureReason(demand, status, need)
		q.observeHealth(key, bad, 0, HealthAlert{Kind: "production_storage_capacity", Store: "queue-file-store", JobID: demand.ID, Attempt: demand.Attempt, Project: demand.Spec.Project, Reason: reason, Recipients: []string{"operator", "project"}})
		return nil
	})

}
