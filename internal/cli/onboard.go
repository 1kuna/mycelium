package cli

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
	text := map[string]*string{
		"--pin": &o.Pin, "--release-version": &o.Version, "--release-sha": &o.SHA,
		"--queue": &o.Queue, "--root": &o.Root, "--config": &o.Config,
	}
	boolean := map[string]*bool{"--ticket-stdin": &o.TicketStdin, "--allow-downgrade": &o.AllowDowngrade}
	for i := 2; i < len(args); i++ {
		arg, value, hasValue := strings.Cut(args[i], "=")
		switch arg {
		case "--enroll":
			if hasValue && value != "true" {
				return o, errors.New("--enroll must be true")
			}
			continue
		case "--ticket":
			return o, errors.New("enrollment ticket requires --ticket-stdin; argv tickets are refused")
		}
		if target := boolean[arg]; target != nil {
			if hasValue && value != "true" && value != "false" {
				return o, errors.New("invalid enrollment boolean")
			}
			*target = !hasValue || value == "true"
			continue
		}
		target := text[arg]
		timeout := arg == "--enrollment-timeout"
		if target == nil && !timeout {
			o.Forward = append(o.Forward, args[i])
			continue
		}
		if !hasValue {
			i++
			if i >= len(args) {
				if timeout {
					return o, errors.New("missing enrollment timeout")
				}
				return o, errors.New("missing enrollment option value")
			}
			value = args[i]
		}
		if timeout {
			d, err := time.ParseDuration(value)
			if err != nil || d <= 0 {
				return o, errors.New("invalid enrollment timeout")
			}
			o.Timeout = d
			continue
		}
		*target = value
		switch arg {
		case "--queue", "--root", "--config":
			o.Forward = append(o.Forward, arg, value)
		}
	}
	return o, nil
}
func enrollmentCommand(args []string, probe myce.MachineProbe, home string, lookup func(string) (myce.WorkerAccount, error)) error {
	probe = myce.BoundSetupProbe(probe)
	o, err := parseEnrollmentCLI(args)
	if err != nil {
		return err
	}
	return myce.RunEnrollment(o, probe, home, myce.RealClock{}, nil, context.WithCancel,
		func(args []string, installer myce.SetupInstaller) error {
			return setupCommandWithInstallerTimeout(args, probe, home, lookup, installer, context.WithCancel)
		}, myce.WaitEnrollment, os.Stdin, os.Stdout)
}
