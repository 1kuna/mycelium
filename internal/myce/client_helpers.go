package myce

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"time"
)

// SubmitAndWait can be called again after a transport error with the same spec
// and submission key. The queue reconciles it to the original job.
func (c Client) SubmitAndWait(ctx context.Context, spec Spec) (*Job, error) {
	if spec.SubmissionKey == "" {
		return nil, errors.New("submit-and-wait requires submission_key")
	}
	j, err := c.Submit(ctx, spec)
	if err != nil {
		return nil, err
	}
	return c.Wait(ctx, j.ID)
}

// Wait follows a job through the queue's wait route until it ends, then
// reads its whole record. Waiting never cancels the job.
func (c Client) Wait(ctx context.Context, id string) (*Job, error) {
	var after map[string]uint64
	for {
		reply, err := c.WaitBatch(ctx, []string{id}, after, WaitBatchMaxSeconds)
		if err != nil {
			return nil, err
		}
		if state := reply.Jobs[0]; state.Terminal() {
			return c.GetJob(ctx, state.ID)
		} else {
			after = map[string]uint64{state.ID: state.Revision}
		}
	}
}

// Submit retries only identical keyed intent after an ambiguous transport
// failure or explicit overload, paced by observations until owner cancellation.
func (c Client) Submit(ctx context.Context, spec Spec) (*Job, error) {
	ctx, cancel := c.apiContext(ctx)
	defer cancel()
	var j Job
	path := "/api/jobs"
	if CompletionTarget(ctx) != "" {
		path = completionSubmitPath
	}
	pace := ClientPace{}
	for {
		started := c.clock().Now()
		err := c.callOnce(ctx, "POST", path, spec, &j)
		if err == nil {
			return &j, nil
		}
		var transport *url.Error
		var api *HTTPError
		retry := !IsTLSIdentityError(err) && (errors.As(err, &transport) || errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, io.EOF)) || errors.As(err, &api) && (api.Status == 429 || api.Status == 503)
		if spec.SubmissionKey == "" || !retry || ctx.Err() != nil {
			return nil, err
		}
		pace.Observe(c.clock().Now().Sub(started), false)
		if err := c.pause(ctx, pace.Delay(c.clock().Now(), time.Time{}, err, c.Jitter)); err != nil {
			return nil, err
		}
	}
}

// GetJob reads one Job, including MemoryAttempts with each ended attempt's
// observed peak/counters and resolved envelope, independently of learning.
// MemoryAttempts retains the first and latest 31 rows; MemoryAttemptsDropped
// counts evictions. Peakless prelaunch attempts are omitted.
// An empty, non-JSON or incomplete Job reply is the
// typed nonretryable job_reply_invalid; a reply that ends mid-document returns
// io.ErrUnexpectedEOF, which RetryStatusRead retries. The Python client
// detects truncation only from transport framing (Content-Length or chunking).
func (c Client) GetJob(ctx context.Context, id string) (*Job, error) {
	return c.getJob(ctx, id, "")
}

// GetJobForStatus omits retained admission transitions, including when an
// older queue ignores the view selector.
func (c Client) GetJobForStatus(ctx context.Context, id string) (*Job, error) {
	j, err := c.getJob(ctx, id, "?view=status")
	if err != nil {
		return nil, err
	}
	return j, nil
}

func (c Client) getJob(ctx context.Context, id, query string) (*Job, error) {
	var j Job
	invalid := &HTTPError{Status: 502, Code: "job_reply_invalid", Message: "queue returned an invalid Job reply: nonempty id and state are required"}
	if err := c.Call(ctx, "GET", "/api/jobs/"+url.PathEscape(id)+query, nil, &j); err != nil {
		var syntax *json.SyntaxError
		var fieldType *json.UnmarshalTypeError
		if errors.As(err, &syntax) || errors.As(err, &fieldType) || err == io.EOF {
			return nil, invalid
		}
		return nil, err
	}
	if j.ID == "" || j.State == "" {
		return nil, invalid
	}
	return &j, nil
}

func waitStatusPause(ctx context.Context, delay time.Duration) error {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

// IsTLSIdentityError identifies permanent TLS identity/protocol failures without
// exposing certificate, endpoint or credential diagnostics to notifications.
func IsTLSIdentityError(err error) bool {
	var verification *tls.CertificateVerificationError
	var record tls.RecordHeaderError
	if errors.Is(err, errJoiningIdentity) || errors.As(err, &verification) || errors.As(err, &record) {
		return true
	}
	// A restart can interrupt a handshake without changing the peer's identity.
	// Keep explicit verification/record failures above authoritative, even when
	// an error also wraps a connection failure.
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, net.ErrClosed) || errors.Is(err, syscall.ECONNRESET) || errors.Is(err, syscall.ECONNREFUSED) || errors.Is(err, syscall.EPIPE) {
		return false
	}
	var network net.Error
	if errors.As(err, &network) && network.Timeout() {
		return false
	}
	// Go's TLS alerts and several integrity/protocol errors are unexported.
	// Exempt only known shutdown/internal alerts; retain every other TLS refusal
	// (including bad record MAC, Finished hash and protocol version failures).
	for cause := err; cause != nil; cause = errors.Unwrap(cause) {
		message := strings.TrimPrefix(cause.Error(), "remote error: ")
		if message == "tls: internal error" || message == "tls: use of closed connection" || message == "tls: user canceled" {
			continue
		}
		if strings.HasPrefix(message, "tls:") {
			return true
		}
	}
	return false
}

// DownloadFileAtomically verifies one referenced blob before replacing dest.
func (c Client) DownloadFileAtomically(ctx context.Context, ref FileRef, dest string) error {
	if err := os.MkdirAll(filepath.Dir(dest), 0700); err != nil {
		return err
	}
	f, err := os.CreateTemp(filepath.Dir(dest), ".myce-result-*")
	if err != nil {
		return err
	}
	temporary := f.Name()
	defer os.Remove(temporary)
	if err = f.Close(); err != nil {
		return err
	}
	if err = c.DownloadFile(ctx, ref, temporary); err != nil {
		return err
	}
	return os.Rename(temporary, dest)
}

// jobPrefixLength is the shortest job ID prefix the queue resolves.
const jobPrefixLength = 8

// FindJob accepts an exact ID or an unambiguous prefix of at least
// jobPrefixLength characters.
func FindJob(jobs []*Job, id string) (*Job, error) {
	for _, j := range jobs {
		if j.ID == id {
			return j, nil
		}
	}
	var match *Job
	if len(id) >= jobPrefixLength {
		for _, j := range jobs {
			if strings.HasPrefix(j.ID, id) {
				if match != nil && match.ID != j.ID {
					return nil, &HTTPError{Status: 409, Code: "job_id_ambiguous", Message: "job ID prefix is ambiguous; use a longer ID"}
				}
				match = j
			}
		}
	}
	if match != nil {
		return match, nil
	}
	return nil, &HTTPError{Status: 404, Code: "job_unknown", Message: "job is unknown; use an exact ID or a unique prefix of at least eight characters", JobID: id}
}
