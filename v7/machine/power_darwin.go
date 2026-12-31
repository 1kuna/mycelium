package machine

import (
	"context"
	"fmt"
	"slices"
	"strings"
)

const (
	startOnConnect = "autorestartatconnect"
	startAfterLoss = "autorestart"
	startNever     = "never"
)

type powerSetting struct{ key, value string }

func (s powerSetting) apply(ctx context.Context) error {
	_, err := run(ctx, "/usr/bin/pmset", "-a", s.key, s.value)
	return err
}

func powerValues(custom string) map[string]string {
	values := map[string]string{}
	for _, line := range strings.Split(custom, "\n") {
		if f := strings.Fields(line); len(f) == 2 {
			values[f[0]] = f[1]
		}
	}
	return values
}

func powerChanges(capabilities string, values map[string]string) []powerSetting {
	startup := startAfterLoss
	if slices.Contains(strings.Fields(capabilities), startOnConnect) {
		startup = startOnConnect
	}
	var changes []powerSetting
	for _, want := range []powerSetting{{"sleep", "0"}, {"displaysleep", "0"}, {"womp", "1"}, {startup, "1"}} {
		got, present := values[want.key]
		if (present || want.key == startOnConnect) && got != want.value {
			changes = append(changes, want)
		}
	}
	return changes
}

func readPower(ctx context.Context) (map[string]string, error) {
	custom, err := run(ctx, "/usr/bin/pmset", "-g", "custom")
	return powerValues(custom), err
}

func pendingPower(ctx context.Context) (map[string]string, []powerSetting, error) {
	caps, err := run(ctx, "/usr/bin/pmset", "-g", "cap")
	if err != nil {
		return nil, nil, err
	}
	values, err := readPower(ctx)
	return values, powerChanges(caps, values), err
}

func checkPower(ctx context.Context) error {
	values, changes, err := pendingPower(ctx)
	if err != nil || len(changes) == 0 {
		return err
	}
	change := changes[0]
	got, present := values[change.key]
	if !present {
		got = "unset"
	}
	return fmt.Errorf("%s is %s, want %s", change.key, got, change.value)
}

func startupPower(values map[string]string) string {
	for _, key := range []string{startOnConnect, startAfterLoss} {
		if values[key] == "1" {
			return key
		}
	}
	return startNever
}

func (m *mac) repairPower(ctx context.Context) error {
	values, changes, err := pendingPower(ctx)
	if err != nil {
		return err
	}
	for _, change := range changes {
		if change.key == "sleep" || change.key == "displaysleep" {
			if err := m.rememberSetting(change.key, values[change.key]); err != nil {
				return err
			}
		}
		if m.StartupBefore == "" && (change.key == startOnConnect || change.key == startAfterLoss) {
			// Save before applying. A failed write or interrupted repair keeps
			// the same undo value on the next check.
			record := m.Record
			record.StartupBefore = startupPower(values)
			if err := record.save(); err != nil {
				return err
			}
			m.Record = record
		}
		if err := change.apply(ctx); err != nil {
			return err
		}
	}
	return nil
}

func startupPowerUndo(before, current string) (powerSetting, error) {
	if before == "" || before == current {
		return powerSetting{}, nil
	}
	switch before {
	case startOnConnect, startAfterLoss:
		return powerSetting{before, "1"}, nil
	case startNever:
		return powerSetting{current, "0"}, nil
	default:
		return powerSetting{}, fmt.Errorf("invalid saved power startup setting %q", before)
	}
}

func (m *mac) restoreStartupPower(ctx context.Context) error {
	if m.StartupBefore == "" {
		return nil
	}
	values, err := readPower(ctx)
	if err != nil {
		return err
	}
	change, err := startupPowerUndo(m.StartupBefore, startupPower(values))
	if err != nil || change.key == "" {
		return err
	}
	return change.apply(ctx)
}
