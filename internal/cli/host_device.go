package cli

import (
	"context"
	"encoding/json"
	"errors"
	"net/url"
	"time"

	"mycelium/internal/myce"
)

func (a CLI) hostDevice(ctx context.Context, args []string) error {
	usage := errors.New("usage: myce host device disable HOST DEVICE [--reason TEXT] | enable HOST DEVICE [--config PATH]")
	if len(args) == 0 || args[0] != "disable" && args[0] != "enable" {
		return usage
	}
	f, authority := a.flags("host device " + args[0])
	var reason string
	if args[0] == "disable" {
		f.StringVar(&reason, "reason", "", "operator reason for withholding this device")
	}
	if err := ParseFlags(f, args[1:]); err != nil {
		return err
	}
	if f.NArg() != 2 {
		return usage
	}
	authority.Owner = true
	c, err := a.connect(*authority)
	if err != nil {
		return err
	}
	defer c.close()
	path := "/api/hosts/" + url.PathEscape(f.Arg(0))
	var status myce.HostMaintenanceStatus
	readCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	err = c.Call(readCtx, "GET", path+"/maintenance", nil, &status)
	cancel()
	if err != nil {
		return err
	}
	d, err := status.ResolveDevice(f.Arg(1))
	if err != nil {
		return err
	}
	var revision uint64
	for _, p := range status.DeviceMaintenance {
		if p.Platform == d.Platform && p.Identity == d.Identity {
			revision = p.Revision
		}
	}
	request := myce.DeviceMaintenanceRequest{Action: args[0], Platform: d.Platform, Identity: d.Identity, Reason: reason, IfRevision: &revision}
	writeCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := c.Call(writeCtx, "POST", path+"/devices/maintenance", request, &status); err != nil {
		return err
	}
	return json.NewEncoder(a.Out).Encode(status)
}
