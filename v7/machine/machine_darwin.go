package machine

import (
	"bytes"
	"context"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"os/user"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"time"

	"golang.org/x/sys/unix"

	"mycelium/v7/client"
	"mycelium/v7/contract"
	"mycelium/v7/localfs"
	jobruntime "mycelium/v7/runtime"
)

const (
	support    = "/Library/Application Support/Mycelium"
	recordPath = support + "/dedicated.json"
	statusPath = support + "/machine-status.json"
	accessPath = support + "/access-check"
	// restartPath exists from an automatic restart until its setting took
	// effect, so a setting that never does can't restart the Mac forever.
	restartPath = support + "/restarted"
	// Helper is the one privileged program: job accounts, process readings
	// and this package's checks.
	Helper       = support + "/job-helper"
	label        = "local.mycelium.machine"
	daemonPlist  = "/Library/LaunchDaemons/" + label + ".plist"
	sudoRule     = "/etc/sudoers.d/90-mycelium-dedicated"
	loginSecret  = "/etc/kcpassword"
	loginWindow  = "/Library/Preferences/com.apple.loginwindow.plist"
	localNetwork = "/Library/Preferences/com.apple.network.local-network.plist"
	updates      = "/Library/Preferences/com.apple.SoftwareUpdate.plist"
	// macOS 27.3 dropped the link that opened Full Disk Access directly.
	privacy  = "x-apple.systempreferences:com.apple.settings.PrivacySecurity.extension"
	interval = 5 * time.Minute

	// Command is the hidden first argument of this package's entry points.
	Command = "__machine"
)

// macOS asks a person before a program may use the local network, once per
// program, and an update can raise the question again. Networks named here
// are exempt for every program (Apple TN3179), so there is nothing to ask.
// All private ranges are named because the Mac may move to another network.
var privateNetworks = []string{"10.0.0.0/8", "172.16.0.0/12", "192.168.0.0/16", "169.254.0.0/16", "fc00::/7", "fe80::/10"}

//go:embed macos-job-pool.sh
var jobPool []byte

// Record says this Mac was dedicated on purpose. It names the hardware, so
// a copy restored onto another Mac does nothing there.
type Record struct {
	Hardware      string            `json:"hardware"`
	User          string            `json:"user"`
	Host          string            `json:"host"`
	Binary        string            `json:"binary"` // the installed worker
	Slots         int               `json:"slots"`
	StartupBefore string            `json:"startup_before,omitempty"`
	IdleBefore    map[string]string `json:"idle_before,omitempty"`
}

func (record Record) save() error {
	data, err := json.Marshal(record)
	if err != nil {
		return err
	}
	return publish(recordPath, data, 0o644)
}

func (record Record) checkInstallUser(user string) error {
	if record.User != user {
		return errors.New("this Mac is dedicated to another account; run myce dedicate --undo before changing accounts")
	}
	return nil
}

type Status struct {
	At       time.Time `json:"at"`
	Version  string    `json:"version"`
	Findings []Finding `json:"findings"`
}

type mac struct {
	Record
	uid string
}

// Care is this machine's line in the fleet's status; "" when it isn't dedicated.
func Care() string {
	if _, err := os.Stat(recordPath); err != nil {
		return ""
	}
	s, err := ReadStatus()
	if err != nil {
		return "machine checks have not reported"
	}
	if time.Since(s.At) > 4*interval {
		return "machine checks stopped at " + s.At.UTC().Format(time.RFC3339)
	}
	return Summary(s.Findings)
}

func ReadStatus() (Status, error) {
	var s Status
	data, err := os.ReadFile(statusPath)
	if err == nil {
		err = json.Unmarshal(data, &s)
	}
	return s, err
}

// Run handles the hidden privileged commands.
func Run(args []string, stdin io.Reader, stdout io.Writer, version string) error {
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()
	if len(args) != 1 {
		return errors.New("one machine action is required")
	}
	if args[0] == "supported" {
		return nil
	}
	if args[0] == "access" {
		// launchd runs the installed worker this way, so macOS applies the
		// permission the real worker has.
		answer := "denied"
		if diskAccess() == nil {
			answer = "granted"
		}
		_, err := io.WriteString(stdout, answer)
		return err
	}
	if os.Geteuid() != 0 {
		return syscall.EPERM
	}
	if args[0] == "install" {
		return installHelper(ctx, stdin)
	}
	if args[0] == "reconcile" {
		// An in-process macOS call can ignore the context. Allow time to
		// publish status after cancellation, then end the launchd invocation.
		watchdog := time.AfterFunc(4*time.Minute+5*time.Second, func() { os.Exit(1) })
		defer watchdog.Stop()
	}
	m, err := load(ctx)
	if err != nil {
		return err
	}
	switch args[0] {
	case "reconcile":
		return m.reconcile(ctx, version)
	case "restart":
		return m.restart(ctx)
	case "release":
		m.uid, err = run(ctx, "/usr/bin/id", "-u", m.User)
		if err != nil {
			return err
		}
		return m.release(ctx, stdout)
	}
	return fmt.Errorf("unknown machine action %q", args[0])
}

func load(ctx context.Context) (*mac, error) {
	var m mac
	info, err := os.Lstat(recordPath)
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() || info.Mode().Perm()&022 != 0 || info.Sys().(*syscall.Stat_t).Uid != 0 {
		return nil, errors.New("the dedication record must be a root-owned file")
	}
	data, err := os.ReadFile(recordPath)
	if err != nil {
		return nil, err
	}
	if err := json.Unmarshal(data, &m.Record); err != nil {
		return nil, err
	}
	id, err := hardware(ctx)
	if err != nil {
		return nil, err
	}
	if id != m.Hardware {
		return nil, errors.New("this Mac is not the one that was dedicated; run myce dedicate here to dedicate it")
	}
	return &m, nil
}

// Request is what setup sends the privileged installer on standard input.
// The password never appears in arguments, the environment or a log.
type Request struct {
	Record
	Password string `json:"password"`
}

func installHelper(ctx context.Context, stdin io.Reader) error {
	// sudo reads its own line first only when it needs a password.
	raw, err := io.ReadAll(io.LimitReader(stdin, 1<<16))
	if err != nil {
		return err
	}
	lines := bytes.Split(bytes.TrimSpace(raw), []byte("\n"))
	var r Request
	if err := json.Unmarshal(lines[len(lines)-1], &r); err != nil {
		return errors.New("invalid setup request")
	}
	if r.Hardware, err = hardware(ctx); err != nil {
		return err
	}
	u, err := user.Lookup(r.User)
	if err != nil {
		return err
	}
	if u.Uid == "0" {
		return errors.New("the worker runs as an ordinary user")
	}
	if previous, err := load(ctx); err == nil {
		// Undo restores the first account's screen lock and preferences
		// before a different account can take ownership of this Mac.
		if err := previous.checkInstallUser(r.User); err != nil {
			return err
		}
	}
	m := mac{Record: r.Record, uid: u.Uid}
	m.StartupBefore = ""
	m.IdleBefore = nil
	// This both proves the password and turns the lock off.
	if err := m.unlockScreen(ctx, r.Password); err != nil {
		return err
	}
	if err := os.MkdirAll(support, 0o755); err != nil {
		return err
	}
	if err := publish(loginSecret, encodeLogin(r.Password), 0o600); err != nil {
		return err
	}
	self, err := os.Executable()
	if err != nil {
		return err
	}
	if err := installSigned(ctx, self); err != nil {
		return err
	}
	if err := saveSound(ctx); err != nil {
		return err
	}
	if err := stopHelper(ctx); err != nil {
		return err
	}
	if previous, err := load(ctx); err == nil {
		m.StartupBefore = previous.StartupBefore
		m.IdleBefore = previous.IdleBefore
	}
	if err := m.Record.save(); err != nil {
		return err
	}
	if err := os.Remove(statusPath); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if err := publish(daemonPlist, []byte(m.daemon()), 0o644); err != nil {
		return err
	}
	_, err = run(ctx, "/bin/launchctl", "bootstrap", "system", daemonPlist)
	return err
}

func stopHelper(ctx context.Context) error {
	_, stopErr := run(ctx, "/bin/launchctl", "bootout", "system/"+label)
	// bootout returns while a running check is still stopping.
	return eventually(ctx, func() error {
		out, err := run(ctx, "/bin/launchctl", "print", "system/"+label)
		if err != nil && strings.Contains(out, "Could not find service") {
			return nil
		}
		return errors.Join(errors.New("could not confirm the dedicated machine helper has stopped"), stopErr, err)
	})
}

// daemon runs one check when the Mac starts, on an interval, and as soon as
// an update replaces the worker.
func (m *mac) daemon() string {
	return `<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0"><dict><key>Label</key><string>` + label + `</string><key>ProgramArguments</key><array><string>` + Helper +
		`</string><string>` + Command + `</string><string>reconcile</string></array><key>RunAtLoad</key><true/><key>ThrottleInterval</key><integer>1</integer><key>StartInterval</key><integer>` +
		strconv.Itoa(int(interval.Seconds())) + `</integer><key>WatchPaths</key><array><string>` + escape(m.Binary) +
		`</string></array><key>StandardErrorPath</key><string>` + support + `/machine.log</string></dict></plist>
`
}

func escape(v string) string {
	return strings.NewReplacer("&", "&amp;", "<", "&lt;", ">", "&gt;").Replace(v)
}

func (m *mac) reconcile(ctx context.Context, version string) error {
	// Restore remote access before touching the worker or its login session.
	findings := Reconcile(ctx, connectivityItems())
	// An update replaced the worker: let its helper run the remaining checks.
	if same, err := sameFile(m.Binary, Helper); err == nil && !same {
		if err := installSigned(ctx, m.Binary); err == nil {
			return syscall.Exec(Helper, os.Args, os.Environ())
		} else {
			findings = append(findings, Finding{Name: "job helper update", State: Failed, Detail: err.Error()})
		}
	}
	uid, err := run(ctx, "/usr/bin/id", "-u", m.User)
	if err != nil {
		findings = append(findings, Finding{Name: "dedicated account", State: Failed, Detail: err.Error()})
		_, statusErr := checkAndReport(ctx, statusPath, version, findings, nil)
		return errors.Join(err, statusErr)
	}
	m.uid = uid
	// The first check after a start can run before the automatic login.
	_ = eventually(ctx, func() error {
		if !m.signedIn(ctx) {
			return errors.New("not signed in")
		}
		return nil
	})
	findings, err = checkAndReport(ctx, statusPath, version, findings, m.items(ctx))
	if err != nil {
		return err
	}
	return m.restartWhenIdle(ctx, findings)
}

func checkAndReport(ctx context.Context, path, version string, findings []Finding, items []Item) ([]Finding, error) {
	findings = append(findings, Reconcile(ctx, items)...)
	data, err := json.Marshal(Status{At: time.Now(), Version: version, Findings: findings})
	if err != nil {
		return nil, err
	}
	return findings, publish(path, data, 0o644)
}

func connectivityItems() []Item {
	return []Item{
		{Name: "Wi-Fi", Check: checkWiFi, Repair: func(ctx context.Context) error {
			device, err := wifiDevice(ctx)
			if err != nil {
				return err
			}
			if _, err := run(ctx, "/usr/sbin/networksetup", "-setairportpower", device, "off"); err != nil {
				return err
			}
			if _, err := run(ctx, "/usr/sbin/networksetup", "-setairportpower", device, "on"); err != nil {
				return err
			}
			return eventually(ctx, func() error { return checkWiFi(ctx) })
		}},
		service("Remote Login", "com.openssh.sshd", "/System/Library/LaunchDaemons/ssh.plist", "22"),
	}
}

func (m *mac) items(ctx context.Context) []Item {
	const addAccess = "In System Settings > Privacy & Security > Full Disk Access, turn on "
	list := []Item{
		{Name: "disk encryption", Check: func(ctx context.Context) error {
			// isactive exits 0 when FileVault is on.
			if out, _ := run(ctx, "/usr/bin/fdesetup", "isactive"); out != "false" {
				return errors.New("FileVault is on, so this Mac stops at a password screen whenever it starts")
			}
			return nil
		}, Person: "Turn FileVault off in System Settings > Privacy & Security", Pane: privacy},
		{Name: "automatic login", Check: m.checkLogin, Repair: func(ctx context.Context) error {
			// Without a working saved password only the person can fix it.
			password, err := savedLogin()
			if err == nil {
				err = m.unlockScreen(ctx, password)
			}
			if err != nil {
				return err
			}
			_, err = run(ctx, "/usr/bin/defaults", "write", loginWindow, "autoLoginUser", "-string", m.User)
			return err
		}, Person: "Run myce dedicate again and enter the current password"},
		{Name: "administrator commands without a password", Check: func(ctx context.Context) error {
			_, err := m.asUser(ctx, "/usr/bin/sudo", "-n", "-k", "/usr/bin/true")
			return err
		}, Repair: m.writeSudoRule},
		{Name: "power", Check: checkPower, Repair: m.repairPower},
		{Name: "screen saver and inactivity logout", Check: m.checkIdle, Repair: m.repairIdle},
		{Name: "restart after a freeze", Check: func(ctx context.Context) error {
			return wantSuffix(ctx, "On", "/usr/sbin/systemsetup", "-getrestartfreeze")
		}, Repair: func(ctx context.Context) error {
			_, err := run(ctx, "/usr/sbin/systemsetup", "-setrestartfreeze", "on")
			return err
		}},
		{Name: "local network without a prompt", Check: checkLocalNetwork, Repair: func(ctx context.Context) error {
			for _, key := range networkKeys {
				if _, err := run(ctx, "/usr/bin/defaults", append([]string{"write", localNetwork, key, "-array"}, privateNetworks...)...); err != nil {
					return err
				}
			}
			return nil
		}},
		service("Screen Sharing", "com.apple.screensharing", "/System/Library/LaunchDaemons/com.apple.screensharing.plist", "5900"),
		{Name: "macOS restarts only when Mycelium says", Check: func(ctx context.Context) error {
			if out, err := run(ctx, "/usr/bin/plutil", "-extract", "AutomaticallyInstallMacOSUpdates", "raw", "-o", "-", updates); err != nil || out != "false" {
				return errors.New("macOS may install an update and restart during a job")
			}
			return nil
		}, Repair: func(ctx context.Context) error {
			_, err := run(ctx, "/usr/bin/defaults", "write", updates, "AutomaticallyInstallMacOSUpdates", "-bool", "false")
			return err
		}},
		{Name: "no search index", Check: func(ctx context.Context) error {
			out, err := run(ctx, "/usr/bin/mdutil", "-a", "-s")
			if err == nil && strings.Contains(out, "Indexing enabled") {
				err = errors.New("Spotlight indexes the files jobs write")
			}
			return err
		}, Repair: func(ctx context.Context) error {
			_, err := run(ctx, "/usr/bin/mdutil", "-a", "-i", "off")
			return err
		}},
		{Name: "worker's Full Disk Access", Check: m.checkWorkerAccess, Person: addAccess + "myce", Pane: privacy},
	}
	if root := m.nasRoot(); root != "" {
		// The remount helper is the repair and runs by itself.
		list = append(list, Item{Name: "NAS share", Check: func(ctx context.Context) error { return m.checkShare(ctx, root) }})
	}
	if jobAccounts(ctx) != nil {
		// Creating them edits the at and cron lists, which macOS protects.
		list = append(list, Item{Name: "helper's Full Disk Access", Check: func(context.Context) error { return diskAccess() },
			Person: addAccess + "job-helper", Pane: privacy})
	}
	list = append(list, Item{Name: "job accounts", Check: jobAccounts, Repair: m.provisionJobs})
	if _, err := os.Stat("/Applications/Xcode.app"); err == nil {
		const xcodebuild = "/Applications/Xcode.app/Contents/Developer/usr/bin/xcodebuild"
		list = append(list, Item{Name: "Xcode licence", Check: func(ctx context.Context) error {
			_, err := run(ctx, xcodebuild, "-license", "check")
			return err
		}, Repair: func(ctx context.Context) error {
			_, err := run(ctx, xcodebuild, "-license", "accept")
			return err
		}})
	}
	// Directory Services and CoreAudio can block inside the helper. Keep
	// them behind the checks that use deadline-aware commands.
	return append(list,
		Item{Name: "worker service", Limit: 20 * time.Second, Check: func(ctx context.Context) error {
			_, err := run(ctx, "/bin/launchctl", "print", "gui/"+m.uid+"/local.mycelium.worker")
			return err
		}, Repair: func(ctx context.Context) error {
			u, err := user.Lookup(m.User)
			if err != nil {
				return err
			}
			_, err = run(ctx, "/bin/launchctl", "bootstrap", "gui/"+m.uid, filepath.Join(u.HomeDir, "Library/LaunchAgents/local.mycelium.worker.plist"))
			return err
		}},
		Item{Name: "silence", Check: checkSound, Repair: repairSound, Limit: 20 * time.Second},
	)
}

// nasRoot is where the worker expects the NAS; "" when it uses none.
func (m *mac) nasRoot() string {
	var cfg contract.NodeConfig
	if data, err := os.ReadFile(filepath.Join(filepath.Dir(m.Binary), "config.json")); err != nil || json.Unmarshal(data, &cfg) != nil {
		return ""
	}
	return cfg.NASRoot
}

func (m *mac) checkShare(ctx context.Context, root string) error {
	// The mount table answers at once even when the NAS has stopped.
	n, err := unix.Getfsstat(nil, unix.MNT_NOWAIT)
	if err != nil {
		return err
	}
	mounts := make([]unix.Statfs_t, n)
	if n, err = unix.Getfsstat(mounts, unix.MNT_NOWAIT); err != nil {
		return err
	}
	for _, mount := range mounts[:n] {
		at := unix.ByteSliceToString(mount.Mntonname[:])
		if mount.Flags&unix.MNT_LOCAL == 0 && (root == at || strings.HasPrefix(root, at+"/")) {
			return nil
		}
	}
	out, err := run(ctx, "/bin/launchctl", "print", "gui/"+m.uid+"/local.mycelium.nas-remount")
	if err != nil {
		return errors.New("not mounted, and its remount helper is not loaded")
	}
	return errors.New("not mounted: " + remountReason(out))
}

// remountReason explains the remount helper's last exit code, which
// deploy/macos-nas-remount.md lists.
func remountReason(service string) string {
	_, rest, _ := strings.Cut(service, "last exit code = ")
	code, _, _ := strings.Cut(rest, "\n")
	code, _, _ = strings.Cut(code, ":")
	switch code {
	case "68":
		return "the NAS can't be found on the network; still trying"
	case "75":
		return "the last try did not finish; still trying"
	case "77":
		return "the NAS rejected the saved login; correct it, then clear the remount helper's hold"
	case "", "0", "(never exited)":
		return "the remount helper is still trying"
	}
	return "the remount helper stopped with code " + code
}

func jobAccounts(context.Context) error {
	for _, path := range []string{support + "/job-pool", support + "/job-leases", support + "/job-scheduler-policy"} {
		if _, err := os.Stat(path); err != nil {
			return err
		}
	}
	return nil
}

var networkKeys = []string{"AllowedWiFiLocalNetworkAddresses", "AllowedEthernetLocalNetworkAddresses"}

func checkLocalNetwork(ctx context.Context) error {
	for _, key := range networkKeys {
		out, err := run(ctx, "/usr/bin/plutil", "-extract", key, "json", "-o", "-", localNetwork)
		var got []string
		if err != nil || json.Unmarshal([]byte(out), &got) != nil {
			return errors.New("macOS may block a new release until someone answers an alert")
		}
		for _, network := range privateNetworks {
			if !slices.Contains(got, network) {
				return fmt.Errorf("%s is missing from %s", network, key)
			}
		}
	}
	info, err := os.Stat(localNetwork)
	if err != nil {
		return err
	}
	boot, err := unix.SysctlTimeval("kern.boottime")
	if err != nil {
		return err
	}
	if info.ModTime().Unix() >= boot.Sec {
		return ErrRestart
	}
	return nil
}

func wifiDevice(ctx context.Context) (string, error) {
	out, err := run(ctx, "/usr/sbin/networksetup", "-listallhardwareports")
	if err != nil {
		return "", err
	}
	if _, rest, ok := strings.Cut(out, "Hardware Port: Wi-Fi\nDevice: "); ok {
		device, _, _ := strings.Cut(rest, "\n")
		return device, nil
	}
	return "", errors.New("this Mac has no Wi-Fi")
}

// checkWiFi asks only whether the Mac has a network, so an outage at the
// queue never resets the radio.
func checkWiFi(ctx context.Context) error {
	if _, err := run(ctx, "/sbin/route", "-n", "get", "default"); err != nil {
		return errors.New("no network route")
	}
	return nil
}

func service(name, id, plist, port string) Item {
	answers := func(ctx context.Context) error {
		c, err := (&net.Dialer{Timeout: 3 * time.Second}).DialContext(ctx, "tcp", "127.0.0.1:"+port)
		if err == nil {
			c.Close()
		}
		return err
	}
	return Item{Name: name, Check: answers, Repair: func(ctx context.Context) error {
		if _, err := run(ctx, "/bin/launchctl", "enable", "system/"+id); err != nil {
			return err
		}
		if _, err := run(ctx, "/bin/launchctl", "bootstrap", "system", plist); err != nil {
			return err
		}
		return eventually(ctx, func() error { return answers(ctx) })
	}, Person: "Turn on " + name + " in System Settings > General > Sharing", Pane: "x-apple.systempreferences:com.apple.Sharing-Settings.extension"}
}

func (m *mac) checkLogin(ctx context.Context) error {
	if out, err := run(ctx, "/usr/bin/plutil", "-extract", "autoLoginUser", "raw", "-o", "-", loginWindow); err != nil || out != m.User {
		return errors.New("this Mac waits at the login window after a restart")
	}
	if !m.signedIn(ctx) {
		return errors.New(m.User + " is not signed in")
	}
	password, err := savedLogin()
	if err != nil {
		return err
	}
	return m.unlockScreen(ctx, password)
}

// unlockScreen turns the screen lock off. macOS refuses a wrong password,
// so it also proves the saved one still works.
func (m *mac) unlockScreen(ctx context.Context, password string) error {
	return m.screenLock(ctx, "off", password)
}

// The lock belongs to the user's login session; from anywhere else macOS
// refuses the change whatever the password.
func (m *mac) screenLock(ctx context.Context, setting, password string) error {
	cmd := command(ctx, "/bin/launchctl", "asuser", m.uid, "/usr/bin/sudo", "-n", "-u", m.User,
		"/usr/sbin/sysadminctl", "-screenLock", setting, "-password", "-")
	cmd.Stdin = strings.NewReader(password + "\n")
	if err := cmd.Run(); err != nil {
		return errors.New("macOS did not accept the login password")
	}
	return nil
}

func (m *mac) signedIn(ctx context.Context) bool {
	_, err := run(ctx, "/bin/launchctl", "print", "gui/"+m.uid)
	return err == nil
}

// macOS keeps the automatic login password in a root-only file, masked with
// this fixed key. sysadminctl can write it too, but on macOS 27 it exits 0
// after failing. Mycelium stores no second copy.
var loginMask = []byte{0x7d, 0x89, 0x52, 0x23, 0xd2, 0xbc, 0xdd, 0xea, 0xa3, 0xb9, 0x1f}

func encodeLogin(password string) []byte {
	out := make([]byte, (len(password)/12+1)*12) // always ends in a zero
	copy(out, password)
	for i := range out {
		out[i] ^= loginMask[i%len(loginMask)]
	}
	return out
}

func decodeLogin(data []byte) string {
	out := bytes.Clone(data)
	for i := range out {
		out[i] ^= loginMask[i%len(loginMask)]
	}
	password, _, _ := bytes.Cut(out, []byte{0})
	return string(password)
}

func savedLogin() (string, error) {
	info, err := os.Lstat(loginSecret)
	if err != nil {
		return "", errors.New("no saved login password")
	}
	if info.Mode().Perm() != 0o600 || info.Sys().(*syscall.Stat_t).Uid != 0 {
		return "", errors.New("the saved login password is readable by others")
	}
	data, err := os.ReadFile(loginSecret)
	if err != nil {
		return "", err
	}
	return decodeLogin(data), nil
}

func (m *mac) writeSudoRule(ctx context.Context) error {
	if strings.ContainsAny(m.User, " \t\n,:=()\\\"#%!") {
		return errors.New("the account name cannot go in a sudo rule")
	}
	temp := support + "/sudo-rule"
	defer os.Remove(temp)
	if err := publish(temp, []byte(m.User+" ALL=(ALL) NOPASSWD: ALL\n"), 0o440); err != nil {
		return err
	}
	if _, err := run(ctx, "/usr/sbin/visudo", "-cf", temp); err != nil {
		return err
	}
	return os.Rename(temp, sudoRule)
}

func diskAccess() error {
	// Only a program with Full Disk Access can open this database.
	f, err := os.Open("/Library/Application Support/com.apple.TCC/TCC.db")
	if err == nil {
		f.Close()
	}
	return err
}

func (m *mac) checkWorkerAccess(ctx context.Context) error {
	const id = "local.mycelium.access"
	uid, _ := strconv.Atoi(m.uid)
	if err := publish(accessPath, nil, 0o600); err != nil {
		return err
	}
	defer os.Remove(accessPath)
	if err := os.Chown(accessPath, uid, -1); err != nil {
		return err
	}
	plist := accessPath + ".plist"
	defer os.Remove(plist)
	if err := publish(plist, []byte(`<?xml version="1.0" encoding="UTF-8"?>
<plist version="1.0"><dict><key>Label</key><string>`+id+`</string><key>RunAtLoad</key><true/><key>ProgramArguments</key><array><string>`+
		escape(m.Binary)+`</string><string>`+Command+`</string><string>access</string></array><key>StandardOutPath</key><string>`+accessPath+`</string></dict></plist>
`), 0o644); err != nil {
		return err
	}
	domain := "gui/" + m.uid
	_, _ = run(ctx, "/bin/launchctl", "bootout", domain+"/"+id)
	if _, err := run(ctx, "/bin/launchctl", "bootstrap", domain, plist); err != nil {
		return err
	}
	defer run(ctx, "/bin/launchctl", "bootout", domain+"/"+id)
	// launchd may put off a RunAtLoad job until something asks for it.
	if _, err := run(ctx, "/bin/launchctl", "kickstart", domain+"/"+id); err != nil {
		return err
	}
	tick := time.NewTicker(50 * time.Millisecond)
	defer tick.Stop()
	ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	for {
		answer, err := os.ReadFile(accessPath)
		switch {
		case err != nil:
			return err
		case string(answer) == "granted":
			return nil
		case string(answer) == "denied":
			return errors.New("macOS denies the worker full disk access")
		}
		select {
		case <-ctx.Done():
			return errors.New("the worker did not answer the access check")
		case <-tick.C:
		}
	}
}

func (m *mac) provisionJobs(ctx context.Context) error {
	cmd := command(ctx, "/bin/bash", "-s", "--", Helper, m.User, strconv.Itoa(m.Slots))
	cmd.Stdin = bytes.NewReader(jobPool)
	if out, err := cmd.CombinedOutput(); err != nil {
		return fmt.Errorf("%w: %s", err, bytes.TrimSpace(out))
	}
	return nil
}

// installSigned copies a release into place as the helper. It checks the
// private copy, so the source can't change between the check and the use.
func installSigned(ctx context.Context, source string) error {
	next := Helper + ".next"
	defer os.Remove(next)
	in, err := os.Open(source)
	if err != nil {
		return err
	}
	defer in.Close()
	out, err := os.OpenFile(next, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o755)
	if err != nil {
		return err
	}
	_, err = io.Copy(out, in)
	if err := errors.Join(err, out.Chown(0, 0), out.Chmod(0o755), out.Sync(), out.Close()); err != nil {
		return err
	}
	self, err := os.Executable()
	if err != nil {
		return err
	}
	// Only the publisher that signed the running helper can replace it.
	info, err := run(ctx, "/usr/bin/codesign", "-dv", self)
	if err != nil {
		return err
	}
	team := ""
	for _, line := range strings.Split(info, "\n") {
		if v, ok := strings.CutPrefix(line, "TeamIdentifier="); ok {
			team = v
		}
	}
	if team == "" || team == "not set" {
		return errors.New("dedicating a Mac needs a signed release")
	}
	requirement := `=anchor apple generic and certificate leaf[field.1.2.840.113635.100.6.1.13] exists and certificate leaf[subject.OU] = "` +
		team + `" and identifier "io.github.1kuna.mycelium"`
	if _, err := run(ctx, "/usr/bin/codesign", "--verify", "--strict", "-R"+requirement, next); err != nil {
		return err
	}
	// A rollback to a release without these checks must not remove the
	// program that keeps this Mac reachable.
	if _, err := run(ctx, next, Command, "supported"); err != nil {
		return err
	}
	cmd := command(ctx, "/bin/bash", "-s", "--", "--publish-verified-helper", next)
	cmd.Stdin = bytes.NewReader(jobPool)
	if out, err := cmd.CombinedOutput(); err != nil {
		return fmt.Errorf("replace macOS job helper: %w: %s", err, bytes.TrimSpace(out))
	}
	return nil
}

// restartWhenIdle restarts for settings that need it: hold new work, let
// running work finish, restart, and lend again afterwards.
func (m *mac) restartWhenIdle(ctx context.Context, findings []Finding) error {
	st, err := m.lending(ctx, "status")
	if err != nil {
		return err
	}
	if !has(findings, Restart) {
		if err := os.Remove(restartPath); err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
		if id, owned := restartHoldID(st); owned {
			if id != "" {
				_, err = m.lending(ctx, "on", "--hold", id)
			} else {
				_, err = m.lending(ctx, "on")
			}
		}
		return err
	}
	if has(findings, Person) {
		return nil // someone may be at the Mac, or it may not come back by itself
	}
	if _, err := os.Stat(restartPath); err == nil {
		return errors.New("a setting still waits for a restart after this Mac restarted for it; not restarting again")
	}
	if otherWork(ctx) {
		return nil
	}
	if st.Off == "" {
		if len(st.Holds) != 0 || len(st.DevicesOff) != 0 {
			return nil
		}
		_, err = m.lending(ctx, "off", "--reason", restartHold)
		return err // the next check reads a report made after the hold
	}
	if !restartHoldAlone(st) || !st.Quiescent {
		return nil
	}
	if err := publish(restartPath, nil, 0o644); err != nil {
		return err
	}
	return m.restart(ctx)
}

// otherWork finds a GitHub Actions job, the one kind of work these Macs run
// that Mycelium's queue doesn't know about.
func otherWork(ctx context.Context) bool {
	_, err := run(ctx, "/usr/bin/pgrep", "-x", "Runner.Worker")
	return err == nil
}

// Hold stops new work here and returns once nothing is running. Setup uses
// it before the first restart.
func Hold(ctx context.Context, c *client.Client, host string) error {
	path := "/api/hosts/" + url.PathEscape(host) + "/maintenance"
	var st contract.HostState
	if err := c.Call(ctx, http.MethodGet, path, nil, &st); err != nil {
		return err
	}
	if st.Off == "" && len(st.Holds) == 0 && len(st.DevicesOff) == 0 {
		if err := c.Call(ctx, http.MethodPost, path, contract.HostOff{Machine: host, Off: true, Reason: restartHold}, &st); err != nil {
			return err
		}
	}
	for {
		if !restartHoldAlone(st) {
			return errors.New("other maintenance holds this Mac; check myce host status " + host)
		}
		if st.Quiescent {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Second):
		}
		if err := c.Call(ctx, http.MethodGet, path, nil, &st); err != nil {
			return err
		}
	}
}

func (m *mac) lending(ctx context.Context, action string, flags ...string) (contract.HostState, error) {
	var st contract.HostState
	// Retry notices go to standard error, so only standard output is read.
	cmd := command(ctx, "/usr/bin/sudo", append(append([]string{"-n", "-H", "-u", m.User, m.Binary, "host", action}, flags...), m.Host)...)
	cmd.Stderr = os.Stderr
	out, err := cmd.Output()
	if err == nil {
		err = json.Unmarshal(out, &st)
	}
	return st, err
}

func (m *mac) restart(ctx context.Context) error {
	if otherWork(ctx) {
		return errors.New("a GitHub Actions job is running")
	}
	_, err := run(ctx, "/sbin/shutdown", "-r", "now")
	return err
}

// release puts the Mac back to one that asks for its password. The worker
// keeps running, with Seatbelt instead of separate job accounts.
func (m *mac) release(ctx context.Context, stdout io.Writer) error {
	// Idle alone isn't enough: a job could start before the helper is gone.
	st, err := m.lending(ctx, "status")
	if err != nil || st.Off == "" || !st.Quiescent {
		return errors.Join(errors.New("turn this Mac off for new work first: myce host off --wait --reason \"Ending dedication\" "+m.Host), err)
	}
	if len(st.DiskCleanup) > 0 {
		return errors.New("finish pending disk cleanup before ending dedication and removing its cleanup helper")
	}
	// First, so a check can't put back what follows. Reload after stopping
	// because the last check may have just saved the undo value.
	if err := stopHelper(ctx); err != nil {
		return err
	}
	if err := jobruntime.PurgeDarwinRetiredAccounts(ctx); err != nil {
		return err
	}
	current, err := load(ctx)
	if err != nil {
		return err
	}
	if err := current.restoreStartupPower(ctx); err != nil {
		return err
	}
	current.uid = m.uid
	if err := current.restoreIdle(ctx); err != nil {
		return err
	}
	password, err := savedLogin()
	if err == nil {
		err = m.screenLock(ctx, "immediate", password)
	}
	errs := []error{err}
	do := func(name string, args ...string) {
		_, err := run(ctx, name, args...)
		errs = append(errs, err)
	}
	do("/usr/bin/defaults", "delete", loginWindow, "autoLoginUser")
	do("/usr/bin/defaults", "delete", updates, "AutomaticallyInstallMacOSUpdates")
	do("/usr/bin/pmset", "-a", "sleep", "1", "displaysleep", "10")
	do("/usr/bin/mdutil", "-a", "-i", "on")
	for _, path := range []string{loginSecret, localNetwork, sudoRule, Helper, statusPath, restartPath, recordPath, daemonPlist} {
		if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
			errs = append(errs, err)
		}
	}
	// Last: without the record, the worker leaves the sound alone.
	errs = append(errs, restoreSound(ctx))
	fmt.Fprintln(stdout, "This Mac asks for its password again. Remote Login, Screen Sharing and the locked job accounts are still there. Restart it to restore the local network prompt. It takes no new work until you run: myce host on "+m.Host)
	return errors.Join(errs...)
}

func hardware(ctx context.Context) (string, error) {
	out, err := run(ctx, "/usr/sbin/ioreg", "-rd1", "-c", "IOPlatformExpertDevice")
	if err != nil {
		return "", err
	}
	if _, rest, ok := strings.Cut(out, `"IOPlatformUUID" = "`); ok {
		id, _, _ := strings.Cut(rest, `"`)
		return id, nil
	}
	return "", errors.New("macOS did not report this Mac's identity")
}

func sameFile(a, b string) (bool, error) {
	x, err := os.ReadFile(a)
	if err != nil {
		return false, err
	}
	y, err := os.ReadFile(b)
	return bytes.Equal(x, y), err
}

func publish(path string, data []byte, mode os.FileMode) error {
	return localfs.PublishTemp(path, ".machine-*", func(f *os.File) error {
		_, err := f.Write(data)
		return errors.Join(err, f.Chmod(mode), f.Sync())
	}, localfs.RenameDurable)
}

func (m *mac) asUser(ctx context.Context, name string, args ...string) (string, error) {
	return run(ctx, "/usr/bin/sudo", append([]string{"-n", "-H", "-u", m.User, name}, args...)...)
}

// eventually gives macOS up to a minute to finish something it has started.
func eventually(ctx context.Context, done func() error) error {
	ctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	for {
		err := done()
		if err == nil {
			return nil
		}
		select {
		case <-ctx.Done():
			return err
		case <-time.After(500 * time.Millisecond):
		}
	}
}

func command(ctx context.Context, name string, args ...string) *exec.Cmd {
	cmd := exec.CommandContext(ctx, name, args...)
	cmd.Env = []string{"LC_ALL=C", "PATH=/usr/bin:/bin:/usr/sbin:/sbin"}
	cmd.Dir, cmd.WaitDelay = "/", time.Second
	return cmd
}

func run(ctx context.Context, name string, args ...string) (string, error) {
	out, err := command(ctx, name, args...).CombinedOutput()
	text := strings.TrimSpace(string(out))
	if err != nil {
		return text, fmt.Errorf("%s: %w: %s", filepath.Base(name), err, text)
	}
	return text, nil
}

func wantSuffix(ctx context.Context, want, name string, args ...string) error {
	out, err := run(ctx, name, args...)
	if err == nil && !strings.HasSuffix(out, want) {
		err = errors.New(out)
	}
	return err
}

// Slots is one job account per logical CPU.
func Slots() int { return runtime.NumCPU() }
