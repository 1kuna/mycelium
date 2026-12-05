package cli

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"mycelium/internal/myce"
)

func (a CLI) host(ctx context.Context, args []string) error {
	if len(args) == 0 {
		return errors.New("usage: myce host drain|disable|resume|device|off|on|status|rebase-memory|placement|profile|role|clear-isolation")
	}
	action := args[0]
	if action == "device" {
		if len(args) < 2 || args[1] != "disable" && args[1] != "enable" {
			return unknownCommand("host device")
		}
		action, args = "device "+args[1], args[1:]
	}
	f, authority := a.flags("host " + action)
	request := myce.HostMaintenanceRequest{Action: action}
	var wait, history, shared, lastResort bool
	var expectedReturn, role string
	var reserve float64
	timeout := 30 * time.Second
	switch action {
	case "off", "drain", "disable", "status":
		f.BoolVar(&wait, "wait", false, "wait for fresh workers and zero known work/cleanup")
		f.DurationVar(&timeout, "timeout", timeout, "bounded wait; timeout never releases custody")
		if action == "off" {
			request.Action = "drain"
		}
		if action == "status" {
			f.BoolVar(&history, "history", false, "include retained history and telemetry")
		} else {
			f.StringVar(&request.Reason, "reason", "", "maintenance reason shown to affected jobs")
			f.StringVar(&expectedReturn, "expected-return", "", "recorded return time (RFC3339)")
		}
		if action == "off" || action == "disable" {
			f.BoolVar(&request.Stop, "stop", false, "disable and stop exact current attempts")
		}
	case "device disable":
		f.StringVar(&request.Reason, "reason", "", "operator reason for withholding this device")
	case "placement":
		f.BoolVar(&lastResort, "last-resort", false, "prefer ordinary admissible hosts before this host")
	case "profile":
		f.BoolVar(&shared, "shared", false, "use shared interactive host profile")
		f.Float64Var(&reserve, "interactive-reserve-gb", 0, "interactive RAM reserve; required with --shared=true")
	case "role":
		f.StringVar(&role, "role", "", "host role: node, services or interactive")
	case "on":
		request.Action = "resume"
	case "resume", "device enable", "rebase-memory", "clear-isolation":
	default:
		return unknownCommand("host " + action)
	}
	if err := ParseFlags(f, args[1:]); err != nil {
		return err
	}
	deviceAction, device := strings.CutPrefix(action, "device ")
	if f.NArg() == 2 {
		switch action {
		case "off":
			deviceAction, device = "disable", true
		case "on":
			deviceAction, device = "enable", true
		}
	}
	if device && f.NArg() != 2 || !device && f.NArg() != 1 {
		return fmt.Errorf("usage: myce host %s HOST [flags]", action)
	}
	if device && (flagSet(f, "wait") || flagSet(f, "timeout") || flagSet(f, "stop") || flagSet(f, "expected-return")) {
		return errors.New("--wait, --timeout, --stop and --expected-return apply to whole hosts")
	}
	if timeout <= 0 {
		return errors.New("timeout must be positive")
	}
	if expectedReturn != "" {
		expected, err := time.Parse(time.RFC3339, expectedReturn)
		if err != nil {
			return errors.New("--expected-return requires an RFC3339 timestamp")
		}
		request.ExpectedReturn = &expected
	}
	switch action {
	case "off":
		if request.Stop {
			request.Action = "disable"
		}
	case "placement":
		request.LastResort = explicitValue(f, "last-resort", &lastResort)
		if request.LastResort == nil {
			return errors.New("placement requires --last-resort=true|false")
		}
	case "profile":
		if !flagSet(f, "shared") || shared && reserve <= 0 || !shared && flagSet(f, "interactive-reserve-gb") {
			return errors.New("profile requires --shared=true --interactive-reserve-gb GiB, or --shared=false")
		}
		request.SharedHost = &myce.SharedHostProfile{InteractiveReserveGB: reserve}
	case "role":
		request.Role = explicitValue(f, "role", &role)
		if request.Role == nil {
			return errors.New("role requires --role node|services|interactive")
		}
	}
	authority.Owner = action != "status"
	c, err := a.connect(*authority)
	if err != nil {
		return err
	}
	defer c.close()
	host := f.Arg(0)
	if device {
		return a.hostDevice(ctx, c.Client, host, f.Arg(1), deviceAction, request.Reason)
	}
	input := &request
	if action == "status" {
		input = nil
	}
	if !wait {
		timeout = 0
	}
	var status *myce.HostMaintenanceStatus
	if history {
		status, err = c.ObserveHostHistory(ctx, host, timeout)
	} else {
		status, err = c.ObserveHostMaintenance(ctx, host, input, timeout)
	}
	if status == nil {
		return err
	}
	if action == "status" && !wait && !status.Healthy {
		err = hostStatusError(*status)
	}
	if encodeErr := json.NewEncoder(myce.StatusJSONWriter{Writer: a.Out}).Encode(status); encodeErr != nil {
		return encodeErr
	}
	return err
}

// Exit contract (#1187, docs/status.md): 0 healthy; 3 degraded, meaning fresh,
// consistent workers with explained faulty components; 1 missing, stale or
// inconsistent worker evidence. Stdout JSON is printed in every case.
func hostStatusError(status myce.HostMaintenanceStatus) error {
	if status.State != "degraded" {
		return errors.New("host health incomplete: missing, stale or inconsistent worker evidence")
	}
	return failure(3, "host degraded: "+strings.Join(status.DegradedReasons(), "; "))
}
