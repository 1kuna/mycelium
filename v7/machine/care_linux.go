package machine

import (
	"context"
	_ "embed"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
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
	started, finished time.Time
	running           bool
	value             string
}

// Only the single background care probe uses this cache. Status always
// reads APT afresh. Refresh and upgrade stamps are checked every time.
var aptCare aptReport

type aptReport struct {
	signature, value string
	at               time.Time
}

// Bound reuse to APT's daily cadence even if an input is missing from the signature.
func (r aptReport) reusable(sig string, now time.Time) bool {
	return sig != "" && sig == r.signature && now.Sub(r.at) < 24*time.Hour
}

func aptSignature(paths ...string) string {
	var b strings.Builder
	for _, pattern := range paths {
		names, err := filepath.Glob(pattern)
		if err != nil {
			return ""
		}
		for _, path := range names {
			st, err := os.Stat(path)
			if os.IsNotExist(err) {
				continue
			}
			if err != nil {
				return ""
			}
			fmt.Fprintf(&b, "%s:%v;", path, st.Sys().(*syscall.Stat_t).Ctim)
		}
	}
	return b.String()
}

func aptStatus(ctx context.Context, fresh bool) string {
	sig := ""
	if !fresh {
		sig = aptSignature("/var/lib/dpkg/status", "/var/lib/apt/lists/*", "/etc/apt/apt.conf", "/etc/apt/apt.conf.d/*", "/etc/apt/sources.list", "/etc/apt/sources.list.d/*", "/usr/bin/unattended-upgrade", "/etc/os-release", "/etc/dgx", "/etc/dgx-release")
		if aptCare.reusable(sig, time.Now()) {
			return aptCare.value
		}
	}
	out, err := exec.CommandContext(ctx, "/usr/bin/python3", "-I", "-c", linuxCare, "status").Output()
	if err != nil {
		return ""
	}
	value := strings.TrimSpace(string(out))
	if !fresh && value != "" {
		aptCare.signature, aptCare.value, aptCare.at = sig, value, time.Now()
	}
	return value
}

func dedicated() bool {
	_, a := os.Lstat(aptFile)
	_, b := os.Lstat(panicFile)
	return !os.IsNotExist(a) || !os.IsNotExist(b) || hasSleepMask("/etc/systemd/system")
}

func hasSleepMask(dir string) bool {
	for _, name := range sleepTargets {
		if target, err := os.Readlink(filepath.Join(dir, name)); err == nil && target == "/dev/./null" {
			return true
		}
	}
	return false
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
			value := linuxProbe(context.Background(), false)
			linuxStatus.Lock()
			linuxStatus.value, linuxStatus.running, linuxStatus.finished = value, false, time.Now()
			linuxStatus.Unlock()
		}()
	}
	return careResult(linuxStatus.value, linuxStatus.started, linuxStatus.finished, time.Now())
}

func careResult(value string, started, finished, now time.Time) string {
	// Match the four missed checks used by Mac care, including a hung first probe.
	if finished.IsZero() {
		finished = started
	}
	if now.Sub(finished) >= 4*interval {
		return "machine checks stopped"
	}
	if value == "" {
		return "machine checks pending"
	}
	return value
}

func LinuxStatus(ctx context.Context) string {
	if !dedicated() {
		return ""
	}
	return linuxProbe(ctx, true)
}

func linuxProbe(ctx context.Context, details bool) string {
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
	policy := make(chan string, 1)
	go func() { policy <- aptStatus(ctx, details) }()
	daily := show("apt-daily.timer", "ActiveState")
	refreshService := show("apt-daily.service", "ActiveState")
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
	if details {
		add(watchdog())
	}
	period, refresh := "", ""
	for _, line := range strings.Split(<-policy, "\n") {
		if strings.HasPrefix(line, "interval=") {
			period = strings.TrimPrefix(line, "interval=")
		} else if strings.HasPrefix(line, "refresh=") {
			refresh = strings.TrimPrefix(line, "refresh=")
		} else if strings.HasPrefix(line, "fact ") {
			if details {
				add(strings.TrimPrefix(line, "fact "))
			}
		} else {
			add(line)
		}
	}
	if period == "" {
		add("update policy unknown")
	}
	if refresh != "" {
		var updated time.Time
		for _, file := range []string{"update-stamp", "update-success-stamp"} {
			if st, err := os.Stat("/var/lib/apt/periodic/" + file); err == nil && st.ModTime().After(updated) {
				updated = st.ModTime()
			}
		}
		var attempted time.Time
		if st, err := os.Stat("/var/lib/systemd/timers/stamp-apt-daily.timer"); err == nil {
			attempted = st.ModTime()
		}
		state := <-refreshService
		add(listFreshness(refresh, updated, attempted, time.Now(), state))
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
		if details {
			add("last successful automatic update " + success.UTC().Format(time.RFC3339))
		}
	} else if details {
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
	if len(notes) == 0 {
		return "current"
	}
	return strings.Join(notes, "; ")
}

// The requesting pass writes its success stamp after reboot-required.
// A later timer firing alone may also represent a failed upgrade.
func restartOverdue(pending, trigger, success time.Time) bool {
	return trigger.After(pending) && !success.Before(trigger)
}

// APT randomizes daily starts. Allow two periods between successes unless
// the timer already attempted a due refresh.
func listFreshness(period string, updated, attempted, now time.Time, state string) string {
	d := aptPeriod(period)
	if updated.IsZero() || (period != "always" && d <= 0) || (period == "always" && attempted.IsZero()) {
		return "package list freshness unknown"
	}
	if (d > 0 && now.Sub(updated) > 2*d) || (due(period, updated, attempted) && (state == "inactive" || state == "failed")) {
		return "package lists stale; held security updates may be missing"
	}
	if state == "" && due(period, updated, attempted) {
		return "package list freshness unknown"
	}
	return ""
}

// apt.systemd.daily compares local midnights and accepts days without a suffix.
func due(period string, last, trigger time.Time) bool {
	if !trigger.After(last) {
		return false
	}
	if period == "always" {
		return true
	}
	midnight := func(t time.Time) time.Time { return time.Date(t.Year(), t.Month(), t.Day(), 0, 0, 0, 0, t.Location()) }
	d := aptPeriod(period)
	return d > 0 && midnight(trigger).Sub(midnight(last)) >= d
}

func aptPeriod(period string) time.Duration {
	if period == "" {
		return 0
	}
	if period[len(period)-1] >= '0' && period[len(period)-1] <= '9' {
		period += "d"
	}
	unit := map[byte]time.Duration{'s': time.Second, 'm': time.Minute, 'h': time.Hour, 'd': 24 * time.Hour}[period[len(period)-1]]
	n, err := strconv.Atoi(period[:len(period)-1])
	if err != nil || n <= 0 {
		return 0
	}
	return time.Duration(n) * unit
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
