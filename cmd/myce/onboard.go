package main

import (
	"context"
	"errors"
	"os"
	"strings"
	"time"

	"mycelium/internal/myce"
)

func parseEnrollmentCLI(args []string) (myce.EnrollmentOptions, error) {
	o := myce.EnrollmentOptions{Version: myce.BuildVersion, Timeout: 2 * time.Minute}
	for i := 2; i < len(args); i++ {
		arg, value, hasValue := strings.Cut(args[i], "=")
		if arg == "--enroll" {
			if hasValue && value != "true" {
				return o, errors.New("--enroll must be true")
			}
			continue
		}
		var target *string
		switch arg {
		case "--ticket-stdin", "--allow-downgrade":
			enabled := true
			if hasValue {
				if value != "true" && value != "false" {
					return o, errors.New("invalid enrollment boolean")
				}
				enabled = value == "true"
			}
			if arg == "--ticket-stdin" {
				o.TicketStdin = enabled
			} else {
				o.AllowDowngrade = enabled
			}
			continue
		case "--pin":
			target = &o.Pin
		case "--ticket":
			return o, errors.New("enrollment ticket requires --ticket-stdin; argv tickets are refused")
		case "--release-version":
			target = &o.Version
		case "--release-sha":
			target = &o.SHA
		case "--queue":
			target = &o.Queue
		case "--root":
			target = &o.Root
		case "--config":
			target = &o.Config
		case "--enrollment-timeout":
			if !hasValue {
				i++
				if i >= len(args) {
					return o, errors.New("missing enrollment timeout")
				}
				value = args[i]
			}
			d, err := time.ParseDuration(value)
			if err != nil || d <= 0 {
				return o, errors.New("invalid enrollment timeout")
			}
			o.Timeout = d
			continue
		}
		if target != nil {
			if !hasValue {
				i++
				if i >= len(args) {
					return o, errors.New("missing enrollment option value")
				}
				value = args[i]
			}
			*target = value
			if arg == "--queue" || arg == "--root" || arg == "--config" {
				o.Forward = append(o.Forward, arg, value)
			}
		} else {
			o.Forward = append(o.Forward, args[i])
		}
	}
	return o, nil
}
func enrollmentCommand(args []string, probe myce.MachineProbe, home string, lookup func(string) (myce.WorkerAccount, error)) (resultErr error) {
	return enrollmentCommandWithTiming(args, boundedSetupProbe(probe), home, lookup, myce.RealClock{}, nil, context.WithCancel)
}

func enrollmentCommandWithTiming(args []string, probe myce.MachineProbe, home string, lookup func(string) (myce.WorkerAccount, error), clock myce.Clock, wait func(context.Context, time.Duration) error, setupTimeout func(context.Context) (context.Context, context.CancelFunc)) (resultErr error) {
	o, err := parseEnrollmentCLI(args)
	if err != nil {
		return err
	}
	return myce.RunEnrollment(o, probe, home, clock, wait, setupTimeout,
		func(args []string, installer myce.SetupInstaller) error {
			return setupCommandWithInstallerTimeout(args, probe, home, lookup, installer, setupTimeout)
		}, myce.WaitEnrollment, os.Stdin, os.Stdout)
}

func hasEnrollmentFlag(args []string, key string) bool { return myce.HasSetupFlag(args, key) }
