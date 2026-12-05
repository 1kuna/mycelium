package myce

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"time"
)

// Waiting only observes. Both deadline and pause are injectable; no timeout can
// discharge an attempt, a preparation or a pending daemon operation.
func (c Client) waitHostMaintenance(ctx context.Context, path string, timeout time.Duration) (HostMaintenanceStatus, error) {
	clock := c.clock()
	pause := c.Pause
	if pause == nil {
		pause = waitStatusPause
	}
	deadline := clock.Now().Add(timeout)
	var status HostMaintenanceStatus
	for {
		if err := ctx.Err(); err != nil {
			return status, err
		}
		remaining := deadline.Sub(clock.Now())
		if remaining <= 0 {
			return status, errors.New("host maintenance wait timed out; custody unchanged")
		}
		callCtx, cancel := context.WithTimeout(ctx, min(5*time.Second, remaining))
		var next HostMaintenanceStatus
		err := c.Call(callCtx, http.MethodGet, path, nil, &next)
		cancel()
		if err != nil {
			return status, err
		}
		status = next
		if status.Quiescent {
			return status, nil
		}
		if err = pause(ctx, min(time.Second, remaining)); err != nil {
			return status, err
		}
	}
}

// ObserveHostMaintenance bounds the control request and optionally reads
// until the queue reports that custody has cleared.
func (c Client) ObserveHostMaintenance(ctx context.Context, host string, request *HostMaintenanceRequest, wait time.Duration) (*HostMaintenanceStatus, error) {
	if request == nil {
		// The adjacent queue ignores this query and returns its maintenance report.
		return c.observeHost(ctx, host, "?view=compact", nil, wait)
	}
	return c.observeHost(ctx, host, "", request, wait)
}

func (c Client) ObserveHostHistory(ctx context.Context, host string, wait time.Duration) (*HostMaintenanceStatus, error) {
	return c.observeHost(ctx, host, "", nil, wait)
}

func (c Client) observeHost(ctx context.Context, host, query string, request *HostMaintenanceRequest, wait time.Duration) (*HostMaintenanceStatus, error) {
	path := "/api/hosts/" + url.PathEscape(host) + "/maintenance" + query
	method := http.MethodGet
	var body any
	if request != nil {
		method, body = http.MethodPost, request
	}
	var status HostMaintenanceStatus
	callCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	err := c.Call(callCtx, method, path, body, &status)
	cancel()
	if err != nil {
		return nil, err
	}
	if wait > 0 {
		status, err = c.waitHostMaintenance(ctx, path, wait)
	}
	return &status, err
}

func (c Client) PreviewHostBudget(ctx context.Context, host string) (HostBudgetSuggestion, error) {
	status, err := c.ObserveHostHistory(ctx, host, 0)
	if err != nil {
		return HostBudgetSuggestion{}, err
	}
	suggestion, err := status.MeasuredBudgetSuggestion()
	if err != nil {
		return HostBudgetSuggestion{}, fmt.Errorf("budget suggestion: %w", err)
	}
	return suggestion, nil
}
