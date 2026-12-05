package myce

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"time"
)

// WaitBatchMaxSeconds is the batch-v1 maximum observation hold.
const WaitBatchMaxSeconds = 20

// WaitBatch observes up to 256 IDs using the batch-v1 contract shared by
// current and previous releases. Terminal payloads are fetched separately.
func (c Client) WaitBatch(ctx context.Context, ids []string, after map[string]uint64, seconds int) (WaitReply, error) {
	seconds = min(WaitBatchMaxSeconds, max(0, seconds))
	if seconds > 0 {
		// The request must survive the hold and normal transit. The owner
		// context can still cancel it before the rounded hold ends.
		client := http.Client{Transport: clientTransport}
		if c.HTTP != nil {
			client = *c.HTTP
		}
		client.Timeout = max(client.Timeout, time.Duration(seconds)*time.Second+clientRecoveryPeriod)
		c.HTTP = &client
	}
	var reply WaitReply
	err := c.Call(ctx, "POST", "/api/wait", WaitRequest{IDs: ids, After: after, Seconds: seconds}, &reply)
	if err != nil {
		var syntax *json.SyntaxError
		var fieldType *json.UnmarshalTypeError
		if errors.As(err, &syntax) || errors.As(err, &fieldType) || err == io.EOF {
			return WaitReply{}, invalidWaitReply()
		}
		return WaitReply{}, err
	}
	if len(reply.Jobs) != len(ids) {
		return WaitReply{}, invalidWaitReply()
	}
	for i, j := range reply.Jobs {
		if j.ID == "" || j.State == "" || j.Revision == 0 || (j.ID != ids[i] && !(len(ids[i]) >= 8 && strings.HasPrefix(j.ID, ids[i]))) {
			return WaitReply{}, invalidWaitReply()
		}
	}
	return reply, nil
}
func invalidWaitReply() error {
	return &HTTPError{Status: 502, Code: "job_reply_invalid", Message: "queue returned an invalid wait reply"}
}

func waitSeconds(ctx context.Context, now, deadline time.Time) int {
	if end, ok := ctx.Deadline(); ok && (deadline.IsZero() || end.Before(deadline)) {
		deadline = end
	}
	if deadline.IsZero() {
		return WaitBatchMaxSeconds
	}
	remaining := min(time.Duration(WaitBatchMaxSeconds)*time.Second, deadline.Sub(now))
	return max(1, int((remaining+time.Second-1)/time.Second))
}
