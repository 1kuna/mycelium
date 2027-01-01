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
	return s.applyTo(ctx, "-c")
}

func (s powerSetting) applyTo(ctx context.Context, source string) error {
	_, err := run(ctx, "/usr/bin/pmset", source, s.key, s.value)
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

func startupTarget(capabilities string) string {
	if slices.Contains(strings.Fields(capabilities), startOnConnect) {
		return startOnConnect
	}
	return startAfterLoss
}

func powerChanges(capabilities string, values map[string]string) []powerSetting {
	startup := startupTarget(capabilities)
	var changes []powerSetting
	for _, want := range []powerSetting{{"sleep", "0"}, {"displaysleep", "0"}, {"womp", "1"}, {startup, "1"}} {
		got, present := values[want.key]
		if (present || want.key == startOnConnect) && got != want.value {
			changes = append(changes, want)
		}
	}
	return changes
}

// pmset -g custom lists separate settings for each power source.
func readPower(ctx context.Context) (map[string]map[string]string, error) {
	out, err := run(ctx, "/usr/bin/pmset", "-g", "custom")
	if err != nil {
		return nil, err
	}
	profiles := map[string]map[string]string{}
	var profile string
	for _, line := range strings.Split(out, "\n") {
		switch strings.TrimSpace(line) {
		case "AC Power:":
			profile = "-c"
		case "Battery Power:":
			profile = "-b"
		case "UPS Power:":
			profile = "-u"
		default:
			if fields := strings.Fields(line); profile != "" && len(fields) == 2 {
				profiles[profile][fields[0]] = fields[1]
			}
			continue
		}
		profiles[profile] = map[string]string{}
	}
	if profiles["-c"] == nil {
		return nil, fmt.Errorf("macOS did not report its AC power settings")
	}
	return profiles, nil
}

type powerChange struct {
	powerSetting
	source, before string
}

func pendingPower(ctx context.Context) ([]powerChange, error) {
	caps, err := run(ctx, "/usr/bin/pmset", "-g", "cap")
	if err != nil {
		return nil, err
	}
	profiles, err := readPower(ctx)
	if err != nil {
		return nil, err
	}
	var pending []powerChange
	for _, source := range []string{"-c", "-b", "-u"} {
		values := profiles[source]
		for _, change := range powerChanges(caps, values) {
			before := values[change.key]
			if change.key == startOnConnect || change.key == startAfterLoss {
				if source != "-c" {
					continue
				}
				before = startupPower(values)
			}
			pending = append(pending, powerChange{change, source, before})
		}
	}
	return pending, nil
}

func checkPower(ctx context.Context) error {
	changes, err := pendingPower(ctx)
	if err != nil || len(changes) == 0 {
		return err
	}
	change := changes[0]
	return fmt.Errorf("%s is %s, want %s", change.key, change.before, change.value)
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
	changes, err := pendingPower(ctx)
	if err != nil {
		return err
	}
	for _, change := range changes {
		key, applied := change.key+":"+change.source, change.value
		if change.key == startOnConnect || change.key == startAfterLoss {
			key, applied = undoStartup, change.key
		}
		if err := m.changeSetting(key, change.before, applied, func() error {
			return change.applyTo(ctx, change.source)
		}); err != nil {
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

func restoreStartupPower(ctx context.Context, before, current string) error {
	change, err := startupPowerUndo(before, current)
	if err != nil || change.key == "" {
		return err
	}
	if err := change.apply(ctx); err != nil || before == startNever {
		return err
	}
	// When both keys are supported, enabling one need not disable the other.
	profiles, err := readPower(ctx)
	if err != nil || startupPower(profiles["-c"]) != current {
		return err
	}
	return (powerSetting{current, "0"}).apply(ctx)
}
