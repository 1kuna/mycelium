package cli

import (
	"context"
	"net/url"
	"time"

	"mycelium/internal/myce"
)

func (a CLI) hostDevice(ctx context.Context, c myce.Client, host, selector, action, reason string) error {
	path := "/api/hosts/" + url.PathEscape(host)
	var status myce.HostMaintenanceStatus
	readCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	err := c.Call(readCtx, "GET", path+"/maintenance", nil, &status)
	cancel()
	if err != nil {
		return err
	}
	d, err := status.ResolveDevice(selector)
	if err != nil {
		return err
	}
	var revision uint64
	for _, p := range status.DeviceMaintenance {
		if p.Platform == d.Platform && p.Identity == d.Identity {
			revision = p.Revision
		}
	}
	deviceAction := "disable"
	if action == "on" {
		deviceAction = "enable"
	}
	request := myce.DeviceMaintenanceRequest{Action: deviceAction, Platform: d.Platform, Identity: d.Identity, Reason: reason, IfRevision: &revision}
	writeCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	return c.Call(writeCtx, "POST", path+"/devices/maintenance", request, a.Out)
}
