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

// SwitchDevice turns one accelerator off or on, fenced on the device record's
// revision. The device resolves to its stable identity, never an ordinal.
func (c Client) SwitchDevice(ctx context.Context, host, device string, off bool, reason string) (HostMaintenanceStatus, error) {
	path := "/api/hosts/" + url.PathEscape(host)
	var status HostMaintenanceStatus
	readCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	err := c.Call(readCtx, http.MethodGet, path+"/maintenance", nil, &status)
	cancel()
	if err != nil {
		return status, err
	}
	d, err := status.ResolveDevice(device)
	if err != nil {
		return status, err
	}
	var revision uint64
	for _, p := range status.DeviceMaintenance {
		if p.Platform == d.Platform && p.Identity == d.Identity {
			revision = p.Revision
		}
	}
	request := DeviceMaintenanceRequest{Action: "enable", Platform: d.Platform, Identity: d.Identity, IfRevision: &revision}
	if off {
		request.Action, request.Reason = "disable", reason
	} else {
		// Clear exactly the quarantine this read showed, never a later one.
		for _, w := range status.Workers {
			for _, reported := range w.Machine.Devices {
				if reported.Platform == d.Platform && reported.Identity == d.Identity && reported.Fault != nil {
					fault := *reported.Fault
					request.ClearFault = &fault
				}
			}
		}
	}
	writeCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	err = c.Call(writeCtx, http.MethodPost, path+"/devices/maintenance", request, &status)
	return status, err
}
