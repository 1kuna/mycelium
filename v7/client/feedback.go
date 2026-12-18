package client

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"

	"mycelium/v7/feedback"
)

// FeedbackScope keeps pending reports attached to the configured endpoint and
// pin. Its name carries neither the queue address nor its credential.
func (c *Client) FeedbackScope() string {
	return fmt.Sprintf("%x", sha256.Sum256([]byte(c.base.String()+"\n"+c.pin)))
}

// SendFeedback makes one attempt. The CLI's durable outbox owns retries.
func (c *Client) SendFeedback(ctx context.Context, report feedback.Report) error {
	if err := c.CheckFeedbackTransport(); err != nil {
		return err
	}
	if c.token == "" {
		return errors.New("feedback requires an authenticated queue")
	}
	if c.FeedbackHasCredential(report) {
		return errors.New("feedback contains the fleet credential")
	}
	b, _ := json.Marshal(report)
	hc := *c.hc
	hc.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	if t, ok := hc.Transport.(*http.Transport); ok {
		direct := t.Clone()
		direct.Proxy = nil
		defer direct.CloseIdleConnections()
		hc.Transport = direct
	}
	direct := &Client{base: c.base, token: c.token, hc: &hc, retryOutput: io.Discard}
	resp, err := direct.attempt(ctx, request{method: http.MethodPost, path: feedback.Path, body: b})
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	var receipt feedback.Receipt
	if err := feedback.Decode(io.LimitReader(resp.Body, 1024), &receipt); err != nil ||
		receipt.ID != report.ID() || receipt.State != "received" {
		return errors.New("feedback receipt was not confirmed")
	}
	return nil
}

func (c *Client) CheckFeedbackTransport() error {
	if c.base.Scheme == "https" || net.ParseIP(c.base.Hostname()).IsLoopback() || c.base.Hostname() == "localhost" {
		return nil
	}
	return errors.New("remote feedback requires an HTTPS queue")
}

func (c *Client) FeedbackHasCredential(report feedback.Report) bool {
	return len(c.token) >= 8 && report.Contains(c.token)
}
