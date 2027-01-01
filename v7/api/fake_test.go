package api

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"mycelium/v7/contract"
)

const token = "tok-SECRET-5f1c2a9e77"

var (
	t0    = time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC)
	ackAt = time.Date(2026, 10, 17, 12, 0, 0, 0, time.UTC) // the documented examples' time
)

// fakeQueue implements contract.Queue and Notifications from memory. When
// block is set, every method waits for it to close first.
type fakeQueue struct {
	mu          sync.Mutex
	block       chan struct{}
	errs        map[string]error
	jobs        map[string]contract.Job
	view        contract.View
	settings    map[string][]byte
	completions map[string]contract.WebhookOutcome
	receivers   map[string]contract.Receiver
	policy      contract.Policy
	parity      []contract.ParityApproval
	seq         uint64
	subs        []chan contract.Event
	after       []uint64 // the sequence each Events call resumed from
	submitted   []contract.SubmitRequest
}

func newFake() *fakeQueue {
	return &fakeQueue{errs: map[string]error{}, jobs: map[string]contract.Job{}, settings: map[string][]byte{},
		completions: map[string]contract.WebhookOutcome{}, receivers: map[string]contract.Receiver{}, view: contract.View{At: t0, Plan: contract.Plan{At: t0}}}
}

func (f *fakeQueue) enter(name string) error {
	if f.block != nil {
		<-f.block
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.errs[name]
}

func (f *fakeQueue) publish(e contract.Event) {
	f.mu.Lock()
	f.seq++
	e.Seq = f.seq
	subs := append([]chan contract.Event(nil), f.subs...)
	f.mu.Unlock()
	for _, s := range subs {
		select {
		case s <- e:
		default: // a stopped subscriber's full buffer
		}
	}
}

func (f *fakeQueue) put(j contract.Job) {
	f.mu.Lock()
	f.jobs[j.ID] = j
	f.mu.Unlock()
}

func (f *fakeQueue) find(id string) (contract.Job, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if j, ok := f.jobs[id]; ok {
		return j, nil
	}
	var hits []contract.Job
	for k, j := range f.jobs {
		if strings.HasPrefix(k, id) {
			hits = append(hits, j)
		}
	}
	switch len(hits) {
	case 1:
		return hits[0], nil
	case 0:
		return contract.Job{}, &contract.APIError{Status: 404, Code: contract.CodeJobUnknown, Message: "job is unknown"}
	}
	return contract.Job{}, &contract.APIError{Status: 400, Code: contract.CodeJobAmbiguous, Message: "job ID prefix is ambiguous; use a longer ID"}
}

func (f *fakeQueue) Submit(ctx context.Context, r contract.SubmitRequest) (contract.Job, error) {
	if err := f.enter("Submit"); err != nil {
		return contract.Job{}, err
	}
	f.mu.Lock()
	f.submitted = append(f.submitted, r)
	f.mu.Unlock()
	return contract.Job{ID: "job-1", State: contract.StateQueued, Spec: r.Spec, Revision: 1}, nil
}

func (f *fakeQueue) SubmissionJob(ctx context.Context, lookup contract.SubmissionLookup) (contract.Job, error) {
	if err := f.enter("SubmissionJob"); err != nil {
		return contract.Job{}, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, j := range f.jobs {
		if j.Spec.Project == lookup.Project && j.Spec.SubmissionKey == lookup.Key && contract.SubmissionFingerprint(j.Spec) == lookup.Fingerprint {
			return j, nil
		}
	}
	return contract.Job{}, &contract.APIError{Status: 404, Code: contract.CodeJobUnknown, Message: "unknown"}
}

func (f *fakeQueue) Job(ctx context.Context, id string) (contract.Job, error) {
	if err := f.enter("Job"); err != nil {
		return contract.Job{}, err
	}
	return f.find(id)
}

func (f *fakeQueue) Wait(ctx context.Context, r contract.WaitRequest) (contract.WaitReply, error) {
	if err := f.enter("Wait"); err != nil {
		return contract.WaitReply{}, err
	}
	var out contract.WaitReply
	for _, id := range r.IDs {
		j, err := f.find(id)
		if err != nil {
			return contract.WaitReply{}, err
		}
		out.Jobs = append(out.Jobs, contract.WaitState{ID: j.ID, State: j.State, Revision: j.Revision})
	}
	return out, nil
}

func (f *fakeQueue) Cancel(ctx context.Context, id string) (contract.Cancellation, error) {
	return f.CancelInProject(ctx, id, "")
}

func (f *fakeQueue) CancelInProject(ctx context.Context, id, project string) (contract.Cancellation, error) {
	if err := f.enter("Cancel"); err != nil {
		return contract.Cancellation{}, err
	}
	j, err := f.find(id)
	if err != nil {
		return contract.Cancellation{}, err
	}
	if project != "" && j.Spec.Project != project {
		return contract.Cancellation{}, refusal(http.StatusForbidden, "job_project_mismatch")
	}
	release, at := "not_applicable", ackAt
	return contract.Cancellation{JobID: &j.ID, Project: j.Spec.Project, SubmissionKey: &j.Spec.SubmissionKey, State: "cancelled", WillNotRun: true, Release: &release, AcknowledgedAt: &at}, nil
}

func (f *fakeQueue) WithdrawReplica(ctx context.Context, id string) (contract.Cancellation, error) {
	return f.Cancel(ctx, id)
}

func (f *fakeQueue) CancelKey(ctx context.Context, project, key string) (contract.Cancellation, error) {
	if err := f.enter("CancelKey"); err != nil {
		return contract.Cancellation{}, err
	}
	release, at := "not_applicable", ackAt
	return contract.Cancellation{Project: project, SubmissionKey: &key, State: "absent", WillNotRun: true, Release: &release, AcknowledgedAt: &at}, nil
}

func (f *fakeQueue) AttachNotify(ctx context.Context, id string, r contract.AttachNotifyRequest) (string, error) {
	return contract.CompletionID(id), nil
}
func (f *fakeQueue) Reprioritize(ctx context.Context, id string, r contract.PriorityRequest) (contract.Job, error) {
	return f.find(id)
}

func (f *fakeQueue) Pause(ctx context.Context, id string, r contract.PauseJobRequest) (contract.Job, error) {
	if err := f.enter("Pause"); err != nil {
		return contract.Job{}, err
	}
	return f.find(id)
}

func (f *fakeQueue) Resume(ctx context.Context, id string, r contract.ResumeJobRequest) (contract.Job, error) {
	if err := f.enter("Resume"); err != nil {
		return contract.Job{}, err
	}
	return f.find(id)
}

func (f *fakeQueue) LogPage(ctx context.Context, id string, after int64, rows int) (contract.LogPage, error) {
	if err := f.enter("Logs"); err != nil {
		return contract.LogPage{}, err
	}
	_, err := f.find(id)
	return contract.LogPage{Chunks: []contract.Log{}}, err
}

func (f *fakeQueue) Ledger(ctx context.Context, id string, after, highWater, limit int) (contract.LedgerPage, error) {
	if err := f.enter("Ledger"); err != nil {
		return contract.LedgerPage{}, err
	}
	_, err := f.find(id)
	return contract.LedgerPage{HighWater: highWater}, err
}

func (f *fakeQueue) PreviewReplicas(context.Context, contract.ReplicaPreviewRequest) (contract.ReplicaPreview, error) {
	return contract.ReplicaPreview{}, nil
}

func (f *fakeQueue) IdleRelease(context.Context, []contract.IdleEngine) contract.IdleRelease {
	return contract.IdleRelease{}
}

func (f *fakeQueue) View(ctx context.Context) (contract.View, error) {
	if err := f.enter("View"); err != nil {
		return contract.View{}, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	v := f.view
	v.Seq = f.seq
	v.Jobs = slices.Clone(v.Jobs)
	return v, nil
}

func (f *fakeQueue) AddExtension(ctx context.Context, e contract.Extension) (contract.ExtensionRegistration, error) {
	return contract.ExtensionRegistration{OK: true}, f.enter("AddExtension")
}

func (f *fakeQueue) Extension(ctx context.Context, digest string) (contract.Extension, error) {
	return contract.Extension{Name: "example", Digest: digest}, f.enter("Extension")
}

func (f *fakeQueue) Extensions(ctx context.Context) ([]contract.Extension, error) {
	return []contract.Extension{{Name: "example"}}, f.enter("Extensions")
}

func (f *fakeQueue) SetReceiver(ctx context.Context, project, name string, r contract.Receiver) error {
	if err := f.enter("SetReceiver"); err != nil {
		return err
	}
	f.mu.Lock()
	f.receivers[project+"/"+name] = r
	f.mu.Unlock()
	return nil
}

func (f *fakeQueue) Leave(ctx context.Context, machine string, now bool) (bool, error) {
	return true, f.enter("Leave")
}

func (f *fakeQueue) SetHostOff(ctx context.Context, r contract.HostOff) (contract.HostState, error) {
	return contract.HostState{Machine: r.Machine, Off: r.Reason}, f.enter("SetHostOff")
}

func (f *fakeQueue) HostState(ctx context.Context, machine string) (contract.HostState, error) {
	return contract.HostState{Machine: machine, Quiescent: true}, f.enter("HostState")
}

func (f *fakeQueue) HostHistory(ctx context.Context, machine string) ([]contract.HostAttempt, error) {
	return []contract.HostAttempt{}, f.enter("HostHistory")
}

func (f *fakeQueue) Policy(ctx context.Context) (contract.Policy, []byte, error) {
	if err := f.enter("Policy"); err != nil {
		return contract.Policy{}, nil, err
	}
	return f.policy, []byte("tiers: []\n"), nil
}

func (f *fakeQueue) SetPolicy(ctx context.Context, yaml []byte, ifRevision uint64) (contract.Policy, error) {
	if err := f.enter("SetPolicy"); err != nil {
		return contract.Policy{}, err
	}
	if ifRevision != f.policy.Revision {
		return contract.Policy{}, &contract.APIError{Status: 409, Code: contract.CodePolicyRevision, Message: "policy revision changed; current revision 7"}
	}
	f.policy.Revision++
	return f.policy, nil
}

func (f *fakeQueue) Parity(ctx context.Context) ([]contract.ParityApproval, error) {
	return f.parity, f.enter("Parity")
}

func (f *fakeQueue) SetParity(ctx context.Context, p contract.ParityApproval, remove bool) error {
	if err := f.enter("SetParity"); err != nil {
		return err
	}
	if !remove {
		f.parity = append(f.parity, p)
	}
	return nil
}

func (f *fakeQueue) Setting(ctx context.Context, key string) ([]byte, error) {
	if err := f.enter("Setting"); err != nil {
		return nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	return bytes.Clone(f.settings[key]), nil
}

func (f *fakeQueue) SetSetting(ctx context.Context, key string, value []byte) error {
	if err := f.enter("SetSetting"); err != nil {
		return err
	}
	f.mu.Lock()
	f.settings[key] = bytes.Clone(value)
	f.mu.Unlock()
	return nil
}

func (f *fakeQueue) CondemnFiles(ctx context.Context, before time.Time) ([]contract.FileRef, error) {
	return nil, f.enter("CondemnFiles")
}

func (f *fakeQueue) FinishFileSweep(context.Context, []contract.FileRef) error {
	return f.enter("FinishFileSweep")
}

func (f *fakeQueue) Events(ctx context.Context, after uint64) (contract.EventStream, error) {
	if err := f.enter("Events"); err != nil {
		return contract.EventStream{}, err
	}
	ch := make(chan contract.Event, 64)
	f.mu.Lock()
	f.subs = append(f.subs, ch)
	f.after = append(f.after, after)
	f.mu.Unlock()
	return contract.EventStream{Events: ch}, nil
}

func (f *fakeQueue) Tick(ctx context.Context) error { return f.enter("Tick") }

func (f *fakeQueue) FetchPrefetch(context.Context, contract.PrefetchRequest) (contract.PrefetchInputs, error) {
	return contract.PrefetchInputs{}, f.enter("FetchPrefetch")
}

func (f *fakeQueue) Checkin(ctx context.Context, c contract.Checkin) (contract.CheckinReply, error) {
	return contract.CheckinReply{Period: time.Second}, f.enter("Checkin")
}

func (f *fakeQueue) Complete(ctx context.Context, r contract.AttemptResult) error {
	return f.enter("Complete")
}

func (f *fakeQueue) PublishCheckpoint(ctx context.Context, p contract.CheckpointPublication) (contract.CheckpointAck, error) {
	return contract.CheckpointAck{Accepted: true, Generation: p.Checkpoint.Generation}, f.enter("PublishCheckpoint")
}

func (f *fakeQueue) AppendLogs(ctx context.Context, b contract.LogBatch) error {
	return f.enter("AppendLogs")
}

func (f *fakeQueue) Sleep(ctx context.Context, n contract.SleepNotice) error { return f.enter("Sleep") }

func (f *fakeQueue) Receiver(ctx context.Context, project, name string) (contract.Receiver, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.receivers[project+"/"+name], nil
}

func (f *fakeQueue) FileStored(ctx context.Context, ref contract.FileRef) error { return nil }

func (f *fakeQueue) EventSequence() uint64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.seq
}

func (f *fakeQueue) CompletionHeads(_ context.Context, now time.Time) ([]contract.CompletionDelivery, time.Time, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	heads := map[string]contract.CompletionDelivery{}
	childrenLive := map[string]bool{}
	superseded := map[string]bool{}
	for _, j := range f.view.Jobs {
		childrenLive[j.ID] = !j.State.Terminal()
		superseded[j.Spec.Supersedes] = true
	}
	var next time.Time
	for _, j := range f.view.Jobs {
		outcome := f.completions[j.ID]
		if !j.State.Terminal() || j.CompletionTarget == "" || j.Batch != nil || superseded[j.ID] || outcome.Delivered {
			continue
		}
		if j.FanOut != nil && j.State != contract.StateSucceeded && slices.ContainsFunc(j.FanOut.Children, func(id string) bool { return childrenLive[id] }) {
			continue
		}
		target := j.Spec.Project + "/" + j.CompletionTarget
		r := f.receivers[target]
		if outcome.RetryAt != nil && now.Before(*outcome.RetryAt) && r.Digest() == outcome.Receiver {
			next = earliest(next, *outcome.RetryAt)
			continue
		}
		if old, ok := heads[target]; !ok || j.ID < old.Payload.JobID {
			heads[target] = j.Completion(outcome, time.Time{})
		}
	}
	var result []contract.CompletionDelivery
	for _, head := range heads {
		result = append(result, head)
	}
	return result, next, nil
}

func (f *fakeQueue) FailedCompletions(context.Context, time.Time) (contract.WebhookRetries, error) {
	return nil, f.enter("FailedCompletions")
}

func (f *fakeQueue) RecordCompletionDelivery(_ context.Context, id string, outcome contract.WebhookOutcome) error {
	if err := f.enter("RecordCompletionDelivery"); err != nil {
		return err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.completions[id] = outcome
	return nil
}

func (f *fakeQueue) completionOutcome(id string) contract.WebhookOutcome {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.completions[id]
}

func (f *fakeQueue) SubmissionHeads(context.Context, time.Time) ([]contract.SubmissionDelivery, *contract.SubmissionDelivery, time.Time, error) {
	return nil, nil, time.Time{}, f.enter("SubmissionHeads")
}

func (f *fakeQueue) FailedSubmissions(context.Context) (contract.WebhookRetries, error) {
	return nil, f.enter("FailedSubmissions")
}

func (f *fakeQueue) RecordSubmissionDelivery(context.Context, string, contract.WebhookOutcome) error {
	return f.enter("RecordSubmissionDelivery")
}

// fakeBlobs answers the file routes with a marker so tests see them reach it.
type fakeBlobs struct{}

func (fakeBlobs) Stat(context.Context, contract.FileRef) (bool, error) { return true, nil }
func (fakeBlobs) Open(context.Context, contract.FileRef) (io.ReadCloser, error) {
	return io.NopCloser(strings.NewReader("")), nil
}
func (fakeBlobs) Put(context.Context, io.Reader, contract.FileRef) error  { return nil }
func (fakeBlobs) Remove(context.Context, contract.FileRef) error          { return nil }
func (fakeBlobs) Expired(context.Context, contract.FileRef) (bool, error) { return false, nil }
func (fakeBlobs) Handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Blobs", r.Method+" "+r.URL.Path)
		w.WriteHeader(http.StatusOK)
	})
}

type call struct {
	method, path, body string
	header             map[string]string
}

func serve(h http.Handler, c call) *httptest.ResponseRecorder {
	var body io.Reader
	if c.body != "" {
		body = strings.NewReader(c.body)
	}
	r := httptest.NewRequest(c.method, c.path, body)
	if _, ok := c.header["Authorization"]; !ok {
		r.Header.Set("Authorization", "Bearer "+token)
	}
	if strings.HasPrefix(c.path, "/api/workers/") {
		r.Header.Set(contract.WorkerProtocolHeader, contract.WorkerProtocol)
	}
	for k, v := range c.header {
		if v == "" {
			r.Header.Del(k)
		} else {
			r.Header.Set(k, v)
		}
	}
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	return w
}

func decodeBody(t *testing.T, w *httptest.ResponseRecorder) map[string]any {
	t.Helper()
	var out map[string]any
	if err := json.Unmarshal(w.Body.Bytes(), &out); err != nil {
		t.Fatalf("body %q: %v", w.Body.String(), err)
	}
	return out
}

func (f *fakeQueue) CapacityHistory(_, _ time.Time) ([]contract.CapacityMiss, error) {
	return f.view.CapacityHistory, f.errs["CapacityHistory"]
}

func (f *fakeQueue) ReadHealthHistory(_ context.Context, _, _, _ time.Time) (contract.Reliability, contract.HealthHistory, error) {
	return contract.Reliability{}, contract.HealthHistory{}, f.errs["Reliability"]
}
