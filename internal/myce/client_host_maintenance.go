package myce

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"time"
)

// HostMaintenance reads one host or applies an explicit maintenance request.
func (c Client) HostMaintenance(ctx context.Context, host string, request *HostMaintenanceRequest) (HostMaintenanceStatus, error) {
	path := "/api/hosts/" + url.PathEscape(host) + "/maintenance"
	var status HostMaintenanceStatus
	if request == nil {
		err := c.Call(ctx, http.MethodGet, path, nil, &status)
		return status, err
	}
	err := c.Call(ctx, http.MethodPost, path, request, &status)
	return status, err
}

// Waiting only observes. Both deadline and pause are injectable; no timeout can
// discharge an attempt, a preparation or a pending daemon operation.
func (c Client) WaitHostMaintenance(ctx context.Context, host string, timeout time.Duration) (HostMaintenanceStatus, error) {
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
		next, err := c.HostMaintenance(callCtx, host, nil)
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
	callCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	status, err := c.HostMaintenance(callCtx, host, request)
	cancel()
	if err != nil {
		return nil, err
	}
	if wait > 0 {
		status, err = c.WaitHostMaintenance(ctx, host, wait)
	}
	return &status, err
}

func (c Client) PreviewHostBudget(ctx context.Context, host string) (HostBudgetSuggestion, error) {
	status, err := c.ObserveHostMaintenance(ctx, host, nil, 0)
	if err != nil {
		return HostBudgetSuggestion{}, err
	}
	suggestion, err := status.MeasuredBudgetSuggestion()
	if err != nil {
		return HostBudgetSuggestion{}, fmt.Errorf("budget suggestion: %w", err)
	}
	return suggestion, nil
}
