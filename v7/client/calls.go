package client

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"sync/atomic"
	"time"

	"mycelium/v7/contract"
)

// JobPath is /api/jobs/ID plus any suffix, with the ID escaped.
func JobPath(id string, rest ...string) string {
	p := "/api/jobs/" + url.PathEscape(id)
	for _, r := range rest {
		p += r
	}
	return p
}

const submitUncertain = "submission may have been accepted; check myce status before submitting again"

// Submit sends one spec. A keyed submission is replayed after a lost reply:
// the queue returns the same job for an identical repeat. A notify target
// goes to /api/jobs/notify in X-Myce-Completion-Target.
func (c *Client) Submit(ctx context.Context, spec contract.Spec, notify string) (contract.Job, error) {
	var job contract.Job
	body, err := json.Marshal(spec)
	if err != nil {
		return job, err
	}
	if spec.OptionalNode != nil && len(body) > contract.RequestBodyLimit {
		spec.OptionalNode = nil
		return c.Submit(ctx, spec, notify)
	}
	r := request{method: http.MethodPost, path: "/api/jobs", body: body, replay: spec.SubmissionKey != ""}
	if notify != "" {
		r.path, r.header = "/api/jobs/notify", http.Header{contract.HeaderCompletionTarget: {notify}}
	}
	var sent atomic.Bool
	if !r.replay {
		r.wrote = &sent
	}
	err = c.do(ctx, r, &job)
	var api *contract.APIError
	if spec.OptionalNode != nil && errors.As(err, &api) && api.Status == http.StatusBadRequest &&
		api.Code == contract.CodeRequestInvalid && api.Field == "optional_node" {
		spec.OptionalNode = nil
		return c.Submit(ctx, spec, notify)
	}
	if err == nil {
		if job.ID != "" {
			return job, nil
		}
		err = errors.New("submission acknowledgement is missing a job ID")
		if !r.replay {
			err = fmt.Errorf("%s: %w", submitUncertain, err)
		}
		return job, err
	}
	if !r.replay && submitReplyUncertain(err, sent.Load()) {
		err = fmt.Errorf("%s: %w", submitUncertain, err)
	}
	return job, err
}

// A generic gateway failure or undecodable acknowledgement can follow a commit.
// A transport failure before sending the request cannot.
func submitReplyUncertain(err error, sent bool) bool {
	var api *contract.APIError
	if errors.As(err, &api) {
		return api.Code == "request_failed" && (api.Status == http.StatusBadGateway ||
			api.Status == http.StatusServiceUnavailable || api.Status == http.StatusGatewayTimeout)
	}
	var syntax *json.SyntaxError
	var shape *json.UnmarshalTypeError
	return sent || errors.As(err, &syntax) || errors.As(err, &shape)
}

// Job reads a job by ID or unique prefix; view is "", "status" or "wait".
func (c *Client) Job(ctx context.Context, id, view string) (contract.Job, error) {
	var job contract.Job
	path := JobPath(id)
	if view != "" {
		path += "?view=" + view
	}
	return job, c.Call(ctx, http.MethodGet, path, nil, &job)
}

// SubmissionJob checks whether a previous submit succeeded without
// uploading anything, even if the queue does not support this route.
func (c *Client) SubmissionJob(ctx context.Context, lookup contract.SubmissionLookup) (contract.Job, error) {
	var job contract.Job
	err := c.Call(ctx, http.MethodPost, "/api/submissions", lookup, &job)
	if err == nil && (job.ID == "" || job.Spec.Project != lookup.Project || job.Spec.SubmissionKey != lookup.Key) {
		return contract.Job{}, errors.New("queue returned a different submission")
	}
	return job, err
}

// WaitSeconds is how long one POST /api/wait is held by the queue.
const WaitSeconds = 25

// Wait long-polls for any listed job's revision to pass its After value.
func (c *Client) Wait(ctx context.Context, w contract.WaitRequest) (contract.WaitReply, error) {
	return c.wait(ctx, w, false)
}

// WaitSnapshot reads current job states once. A supplementary read must
// not delay an already actionable result through a queue outage.
func (c *Client) WaitSnapshot(ctx context.Context, ids []string) (contract.WaitReply, error) {
	return c.wait(ctx, contract.WaitRequest{IDs: ids}, true)
}

func (c *Client) wait(ctx context.Context, w contract.WaitRequest, once bool) (contract.WaitReply, error) {
	var reply contract.WaitReply
	body, err := json.Marshal(w)
	if err != nil {
		return reply, err
	}
	r := request{method: http.MethodPost, path: "/api/wait", body: body, replay: true, singleAttempt: once, hold: time.Duration(w.Seconds) * time.Second}
	return reply, c.do(ctx, r, &reply)
}

// CancelInProject binds cancellation to the project on supporting queues.
// Cancellation is idempotent, so it replays after a lost reply.
func (c *Client) CancelInProject(ctx context.Context, id, project string) (contract.Cancellation, error) {
	var ack contract.Cancellation
	path := JobPath(id, "/cancel") + "?" + url.Values{"project": {project}}.Encode()
	return ack, c.do(ctx, request{method: http.MethodPost, path: path, replay: true}, &ack)
}

// WithdrawReplica releases an ungranted replica, leaving a racing grant intact.
func (c *Client) WithdrawReplica(ctx context.Context, id string) (contract.Cancellation, error) {
	var ack contract.Cancellation
	return ack, c.do(ctx, request{method: http.MethodPost, path: JobPath(id, "/withdraw-replica"), replay: true}, &ack)
}

func (c *Client) CancelKey(ctx context.Context, project, key string) (contract.Cancellation, error) {
	var ack contract.Cancellation
	body, _ := json.Marshal(map[string]string{"project": project, "submission_key": key})
	return ack, c.do(ctx, request{method: http.MethodPost, path: "/api/jobs/cancel", body: body, replay: true}, &ack)
}

// Logs collects the job's visible log after seq. Streaming callers use
// LogPage to process each page without keeping the others.
func (c *Client) Logs(ctx context.Context, id string, after int64) ([]contract.Log, error) {
	var logs []contract.Log
	for {
		page, err := c.LogPage(ctx, id, after)
		if err != nil {
			return nil, err
		}
		logs = append(logs, page.Chunks...)
		if page.Next == 0 {
			return logs, nil
		}
		after = page.Next
	}
}

func (c *Client) LogPage(ctx context.Context, id string, after int64) (contract.LogPage, error) {
	page, legacy, err := c.readLog(ctx, id, "?page=1&after="+strconv.FormatInt(after, 10))
	if err != nil {
		return contract.LogPage{}, err
	}
	if legacy && len(page.Chunks) >= contract.LogPageRows {
		page.Next = page.Chunks[len(page.Chunks)-1].Seq
	}
	if page.Next != 0 && (page.Next <= after || len(page.Chunks) == 0 || page.Next != page.Chunks[len(page.Chunks)-1].Seq) {
		return contract.LogPage{}, errors.New("log reply has an invalid continuation cursor")
	}
	return page, nil
}

func (c *Client) readLog(ctx context.Context, id, query string) (page contract.LogPage, legacy bool, err error) {
	var raw []byte
	if err = c.Call(ctx, http.MethodGet, JobPath(id, "/logs"+query), nil, &raw); err != nil {
		return
	}
	raw = bytes.TrimSpace(raw)
	legacy = len(raw) > 0 && (raw[0] == '[' || bytes.Equal(raw, []byte("null")))
	if legacy {
		err = json.Unmarshal(raw, &page.Chunks)
	} else {
		err = json.Unmarshal(raw, &page)
	}
	if err != nil {
		err = fmt.Errorf("job %s log reply not understood: %w", id, err)
	}
	return
}

// Status reads the status document; query is already encoded ("" for none).
func (c *Client) Status(ctx context.Context, query string) ([]byte, error) {
	var raw []byte
	path := "/api/status"
	if query != "" {
		path += "?" + query
	}
	if err := c.Call(ctx, http.MethodGet, path, nil, &raw); err != nil {
		return nil, err
	}
	if document := bytes.TrimSpace(raw); len(document) == 0 || document[0] != '{' || !json.Valid(document) {
		return nil, errors.New("status document is not a JSON object")
	}
	return raw, nil
}

// Leave stops new work on a machine and moves its running work; now stops
// everything. The reply says whether a non-resumable job holds it.
func (c *Client) Leave(ctx context.Context, machine string, now bool) (waitingForNonResumable bool, err error) {
	var reply struct {
		Waiting bool `json:"waiting_for_non_resumable"`
	}
	err = c.Call(ctx, http.MethodPost, "/api/workers/"+url.PathEscape(machine)+"/leave", map[string]bool{"now": now}, &reply)
	return reply.Waiting, err
}

// ---- contract.WorkerAPI -------------------------------------------------

var _ contract.WorkerAPI = (*Client)(nil)

// Worker calls are single attempts: the worker paces its own check-ins and
// resends its whole state on the next one.
func (c *Client) worker(ctx context.Context, path string, in, out any) error {
	body, err := json.Marshal(in)
	if err != nil {
		return err
	}
	return c.do(ctx, request{method: http.MethodPost, path: path, body: body}, out)
}

func (c *Client) Checkin(ctx context.Context, in contract.Checkin) (contract.CheckinReply, error) {
	var reply contract.CheckinReply
	body, err := in.CheckinWire()
	if err != nil {
		return reply, err
	}
	// Only the worker can mark a retried inventory stale, including after a 429.
	header := make(http.Header)
	if in.TerminalGeneration != "" {
		header.Set(contract.TerminalGenerationHeader, in.TerminalGeneration)
	}
	if in.DeliveryNumber != 0 {
		header.Set(contract.CheckinDeliveryHeader, in.DeliverySession+"/"+strconv.FormatUint(in.DeliveryNumber, 10))
	}
	return reply, c.do(ctx, request{method: http.MethodPost, path: "/api/workers/checkin", body: body, header: header, singleAttempt: true}, &reply)
}

// WatchCheckins runs independently of the worker's control exchanges.
// Whatever goes wrong, it asks again, as the queue takes a machine that asks for
// nothing as gone: only a refused login or version ends it.
func (c *Client) WatchCheckins(ctx context.Context, id contract.WorkerSession, wake func()) {
	body, _ := json.Marshal(id)
	r := request{method: http.MethodPost, path: "/api/workers/checkin-hint", body: body, hold: contract.CheckinHintWait}
	pause := time.Second
	for ctx.Err() == nil {
		var early bool
		if err := c.do(ctx, r, &early); err != nil {
			var api *contract.APIError
			if errors.As(err, &api) && (api.Status == http.StatusUnauthorized || api.Status == http.StatusUpgradeRequired) {
				return
			}
			select {
			case <-ctx.Done():
				return
			case <-time.After(pause):
			}
			if r.queueUnavailable(err) || api != nil && api.Status == http.StatusInternalServerError {
				pause = time.Second
			} else { // a queue without hints isn't asked every second
				pause = min(2*pause, 30*time.Second)
			}
			continue
		}
		pause = time.Second
		if early {
			wake()
		}
	}
}

func (c *Client) Complete(ctx context.Context, r contract.AttemptResult) error {
	return c.worker(ctx, "/api/workers/complete", r, nil)
}

func (c *Client) PublishCheckpoint(ctx context.Context, p contract.CheckpointPublication) (contract.CheckpointAck, error) {
	var ack contract.CheckpointAck
	return ack, c.worker(ctx, "/api/workers/checkpoint", p, &ack)
}

func (c *Client) AppendLogs(ctx context.Context, b contract.LogBatch) error {
	return c.worker(ctx, "/api/workers/log-batch", b, nil)
}

func (c *Client) Sleep(ctx context.Context, n contract.SleepNotice) error {
	return c.worker(ctx, "/api/workers/sleep", n, nil)
}

func (c *Client) PullPipeline(ctx context.Context, r contract.PipelinePull) (contract.PipelineLeases, error) {
	var out contract.PipelineLeases
	err := c.worker(ctx, "/api/workers/pipeline/pull", r, &out)
	return out, err
}

func (c *Client) SettlePipeline(ctx context.Context, r contract.PipelineSettlement) error {
	return c.worker(ctx, "/api/workers/pipeline/settle", r, nil)
}
