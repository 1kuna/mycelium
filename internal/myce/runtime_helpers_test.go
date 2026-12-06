package myce

import (
	"context"
	"encoding/base64"
	"net/http"
	"strconv"
	"time"
)

func (m *availabilityMonitor) sample(s OwnerSignals) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.current = m.policy.evaluate(s)
	if !m.current.Available {
		m.cancel()
	} else if m.work.Err() != nil {
		m.work, m.cancel = context.WithCancel(context.Background())
	}
}

func (n *checkpointAvailability) run(key string, fn func() (bool, error)) (bool, error) {
	return n.runProgress(key, func(func()) (bool, error) { return fn() })
}

func snapshotEnvironment(r EnvironmentRecipe, platform string) (EnvironmentRecipe, error) {
	return snapshotEnvironmentFiles(r, platform, "queue-working-directory", "", nil)
}

func (q *Queue) touchCurveLabel(id string) {
	if q.records != nil && q.records.updating {
		if _, touched := q.records.staleness[id]; !touched {
			q.records.staleness[id] = q.s.WorkObservations[id].StaleReason
		}
	}
}

// beginCheckin records a check-in before it waits for q.mu. The returned
// settle is idempotent. Only the last accepted current session gets pending
// credit. Rejection removes its credit; cancellation grants only a measured
// reconnect opportunity, never refreshing accepted LastSeen. An abandoned arrival
// cannot hide silence after the queue has had enough service opportunities.
func (q *Queue) beginWorkerCheckin(machine, session string, period time.Duration, active bool, contexts ...context.Context) func(accepted bool) {
	_, settle := q.trackWorkerCheckin(machine, session, period, active, contexts...)
	return settle
}

func (s *waitStateIndex) wait(ctx context.Context, request WaitRequest) (WaitReply, error) {
	reply, _, err := s.waitFor(ctx, request, time.Duration(request.Seconds)*time.Second)
	return reply, err
}

func (m *hostInventoryObserver) snapshot() ([]MachineDevice, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.snapshotLocked()
}

func setUploadHeaders(req *http.Request, ref FileRef) {
	req.Header.Set("Upload-Length", strconv.FormatInt(ref.SizeBytes, 10))
	req.Header.Set("Upload-Metadata", "sha256 "+base64.StdEncoding.EncodeToString([]byte(ref.SHA256)))
}
