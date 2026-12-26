package machine

import (
	"context"
	_ "embed"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"
)

//go:embed dedicate-linux.py
var linuxCare string

const (
	panicFile = "/etc/sysctl.d/99-zz-myce-dedicate.conf"
	aptFile   = "/etc/apt/apt.conf.d/99zz-myce-dedicate"
	interval  = 5 * time.Minute // Same cadence as Mac care.
)

var sleepTargets = []string{"sleep.target", "suspend.target", "hibernate.target", "hybrid-sleep.target", "suspend-then-hibernate.target"}

func LinuxSetup(ctx context.Context, action string) *exec.Cmd {
	return exec.CommandContext(ctx, "/usr/bin/sudo", append([]string{"/usr/bin/python3", "-I", "-c", linuxCare, action}, sleepTargets...)...)
}

var linuxStatus struct {
	sync.Mutex
	started time.Time
	running bool
	value   string
}

func dedicated() bool {
	_, a := os.Lstat(aptFile)
	_, b := os.Lstat(panicFile)
	return !os.IsNotExist(a) || !os.IsNotExist(b)
}

// Care never waits for a system probe on a heartbeat.
func Care() string {
	if !dedicated() {
		return ""
	}
	linuxStatus.Lock()
	defer linuxStatus.Unlock()
	if !linuxStatus.running && time.Since(linuxStatus.started) >= interval {
		linuxStatus.running = true
		linuxStatus.started = time.Now()
		go func() {
			value := LinuxStatus(context.Background())
			linuxStatus.Lock()
			linuxStatus.value, linuxStatus.running = value, false
			linuxStatus.Unlock()
		}()
	}
	if linuxStatus.value == "" {
		return "machine checks pending"
	}
	return linuxStatus.value
}

func LinuxStatus(ctx context.Context) string {
	if !dedicated() {
		return ""
	}
	var notes []string
	add := func(s string) {
		if s != "" {
			notes = append(notes, s)
		}
	}
	if b, e := os.ReadFile("/proc/sys/kernel/panic"); e != nil {
		add("panic unknown")
	} else if strings.TrimSpace(string(b)) != "10" {
		add("check kernel.panic")
	}
	if st, e := os.Lstat(panicFile); e != nil || !st.Mode().IsRegular() {
		add("panic setting missing or replaced")
	} else if b, e := os.ReadFile(panicFile); e != nil || string(b) != "kernel.panic=10\n" {
		add("check persistent panic setting")
	}
	// Start independently so a hung system utility cannot starve other probes.
	ctx, cancel := context.WithTimeout(ctx, interval)
	defer cancel()
	probe := func(name string, args ...string) <-chan string {
		result := make(chan string, 1)
		go func() {
			cmd := exec.CommandContext(ctx, name, args...)
			cmd.Env = append(os.Environ(), "LC_ALL=C")
			out, err := cmd.Output()
			if err != nil {
				result <- ""
				return
			}
			result <- strings.TrimSpace(string(out))
		}()
		return result
	}
	show := func(unit, property string) <-chan string {
		return probe("systemctl", "show", unit, "-p", property, "--value")
	}
	desktop := show("display-manager.service", "LoadState")
	masks := make([]<-chan string, len(sleepTargets))
	for i, name := range sleepTargets {
		masks[i] = show(name, "LoadState")
	}
	boots := probe("last", "-x", "-F", "-n", "2", "reboot", "shutdown")
	policy := probe("/usr/bin/python3", "-I", "-c", linuxCare, "status")
	daily := show("apt-daily.timer", "ActiveState")
	upgrade := show("apt-daily-upgrade.timer", "ActiveState")
	service := show("apt-daily-upgrade.service", "ActiveState")
	switch <-desktop {
	case "not-found", "masked":
	case "":
		add("desktop login unknown")
	default:
		add("desktop login configured")
	}
	for i, unit := range sleepTargets {
		switch <-masks[i] {
		case "masked":
		case "":
			add(unit + " unknown")
		default:
			add(unit + " not masked")
		}
	}
	add(history(<-boots))
	add(watchdog())
	period := ""
	for _, line := range strings.Split(<-policy, "\n") {
		if strings.HasPrefix(line, "interval=") {
			period = strings.TrimPrefix(line, "interval=")
		} else {
			add(line)
		}
	}
	if period == "" {
		add("update policy unknown")
	}
	for i, timer := range []string{"apt-daily.timer", "apt-daily-upgrade.timer"} {
		state := <-[]<-chan string{daily, upgrade}[i]
		if state == "" {
			add(timer + " unknown")
		} else if state != "active" {
			add(timer + " inactive")
		}
	}
	last, err := os.Stat("/var/lib/apt/periodic/upgrade-stamp")
	var success time.Time
	if err == nil {
		success = last.ModTime()
		add("last successful automatic update " + success.UTC().Format(time.RFC3339))
	} else {
		add("last successful automatic update unknown")
	}
	trigger, timerErr := os.Stat("/var/lib/systemd/timers/stamp-apt-daily-upgrade.timer")
	if pending, e := os.Stat("/run/reboot-required"); e == nil {
		if timerErr == nil && restartOverdue(pending.ModTime(), trigger.ModTime(), success) {
			add("restart pending (overdue since next successful update)")
		} else {
			add("restart pending")
		}
	} else if !os.IsNotExist(e) {
		add("restart pending unknown")
	}
	if timerErr != nil {
		add("update schedule unknown")
	} else if due(period, success, trigger.ModTime()) {
		switch <-service {
		case "inactive", "failed":
			add("automatic updates overdue")
		case "":
			add("update schedule unknown")
		}
	}
	return strings.Join(notes, "; ")
}

// The requesting pass writes its success stamp after reboot-required.
// A later timer firing alone may also represent a failed upgrade.
func restartOverdue(pending, trigger, success time.Time) bool {
	return trigger.After(pending) && !success.Before(trigger)
}

// apt.systemd.daily compares local midnights and accepts days without a suffix.
func due(period string, last, trigger time.Time) bool {
	if !trigger.After(last) {
		return false
	}
	if period == "always" {
		return true
	}
	if period == "" {
		return false
	}
	if period[len(period)-1] >= '0' && period[len(period)-1] <= '9' {
		period += "d"
	}
	unit := map[byte]time.Duration{'s': time.Second, 'm': time.Minute, 'h': time.Hour, 'd': 24 * time.Hour}[period[len(period)-1]]
	n, err := strconv.Atoi(period[:len(period)-1])
	midnight := func(t time.Time) time.Time { return time.Date(t.Year(), t.Month(), t.Day(), 0, 0, 0, 0, t.Location()) }
	return err == nil && n > 0 && unit > 0 && midnight(trigger).Sub(midnight(last)) >= time.Duration(n)*unit
}

func history(records string) string {
	seen := false
	for _, line := range strings.Split(records, "\n") {
		fields := strings.Fields(line)
		if len(fields) < 3 || fields[1] != "system" {
			continue
		}
		if fields[0] == "shutdown" && fields[2] == "down" && seen {
			return ""
		}
		if fields[0] == "reboot" && fields[2] == "boot" {
			if seen {
				return "restarted without a shutdown (crash or power loss)"
			}
			seen = true
		}
	}
	return "restart history unknown"
}

func watchdog() string {
	devices, err := filepath.Glob("/sys/class/watchdog/watchdog[0-9]*")
	unknown := err != nil
	for _, dev := range devices {
		id, e := os.ReadFile(dev + "/identity")
		state, s := os.ReadFile(dev + "/state")
		if e != nil || s != nil {
			unknown = true
			continue
		}
		if !strings.Contains(string(id), "Software Watchdog") && strings.TrimSpace(string(state)) == "active" {
			return "hardware watchdog active"
		}
	}
	if unknown {
		return "hardware watchdog unknown"
	}
	return "hardware watchdog inactive"
}
