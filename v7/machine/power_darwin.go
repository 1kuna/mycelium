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
)

type powerSetting struct{ key, value string }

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
				if before == "" {
					before = "0"
				}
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

func (m *mac) repairPower(ctx context.Context) error {
	changes, err := pendingPower(ctx)
	if err != nil {
		return err
	}
	for _, change := range changes {
		if err := m.changeSetting(change.key+":"+change.source, change.before, change.value, func() error {
			return change.applyTo(ctx, change.source)
		}); err != nil {
			return err
		}
	}
	return nil
}

func powerUndoSetting(ctx context.Context, journalKey string) (undoSetting, bool) {
	key, source, ok := strings.Cut(journalKey, ":")
	if !ok || !slices.Contains([]string{"-c", "-b", "-u"}, source) ||
		!slices.Contains([]string{"sleep", "displaysleep", "womp", startOnConnect, startAfterLoss}, key) {
		return undoSetting{}, false
	}
	return undoSetting{journalKey, key, func() (string, error) {
		values, err := readPower(ctx)
		value := values[source][key]
		if value == "" && source == "-c" && (key == startOnConnect || key == startAfterLoss) {
			value = "0"
		}
		return value, err
	}, func(before string) error { return (powerSetting{key, before}).applyTo(ctx, source) }}, true
}
