// Package install puts myce on a machine and takes it off again: install,
// uninstall, invite, join, leave and release. Install measures what it can
// and asks only for what it can't (the queue address and the fleet token).
// The token goes to a 0600 file and is never printed.
package install

import (
	"bufio"
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"runtime"
	"strings"
	"syscall"
	"time"

	"mycelium/v7/client"
	"mycelium/v7/contract"
)

// Handles reports whether args name a command this package runs. Plain
// `myce join` (no --ticket) is the worker role, which v7/cmd runs.
func Handles(args []string) bool {
	if len(args) == 0 {
		return false
	}
	switch args[0] {
	case "install", "uninstall", "invite", "leave", "release":
		return true
	case "join":
		for _, a := range args[1:] {
			if a == "--ticket" || strings.HasPrefix(a, "--ticket=") || a == "-ticket" {
				return true
			}
		}
	}
	return false
}

// Main runs one install-side command and returns its exit code.
func Main(args []string, stdout, stderr io.Writer) int {
	if !Handles(args) {
		fmt.Fprintln(stderr, "usage: myce install|uninstall|invite|join|leave|release")
		return 2
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	commands := map[string]func(context.Context, []string, io.Writer, io.Writer) error{
		"install": installCmd, "uninstall": uninstallCmd, "invite": inviteCmd, "join": joinCmd, "leave": leaveCmd, "release": releaseCmd,
	}
	err := commands[args[0]](ctx, args[1:], stdout, stderr)
	if err == nil || errors.Is(err, flag.ErrHelp) {
		return 0
	}
	msg := err.Error()
	if t := os.Getenv(contract.EnvToken); t != "" {
		msg = strings.ReplaceAll(msg, t, "[redacted]")
	}
	fmt.Fprintln(stderr, msg)
	var coded *codeError
	if errors.As(err, &coded) {
		return coded.code
	}
	return 1
}

type codeError struct {
	code int
	err  error
}

func (e *codeError) Error() string { return e.err.Error() }

// Layout is where one role lives. Root prefixes every path, so a test (or
// a dry run) can install into a temporary directory without touching the
// real system; with a root set, no service manager is called.
type Layout struct {
	Root, Home, OS, Role string
}

func (l Layout) base() string {
	return filepath.Join(l.Root, l.Home, ".local", "share", "mycelium", l.Role)
}

func (l Layout) Config() string    { return filepath.Join(l.base(), "config.json") }
func (l Layout) Binary() string    { return filepath.Join(l.base(), "myce") }
func (l Layout) TokenFile() string { return filepath.Join(l.base(), "token") }
func (l Layout) State() string     { return filepath.Join(l.base(), "state") }

// Unit keeps r6.77's unit names, so the cutover replaces units in place.
func (l Layout) Unit() string {
	if l.OS == "linux" {
		return filepath.Join(l.Root, l.Home, ".config", "systemd", "user", "myce-"+l.Role+".service")
	}
	return filepath.Join(l.Root, l.Home, "Library", "LaunchAgents", "local.mycelium."+l.Role+".plist")
}

func localLayout(root, role string) (Layout, error) {
	home, err := os.UserHomeDir()
	if runtime.GOOS != "linux" && runtime.GOOS != "darwin" {
		err = errors.New("only Linux systemd user units and macOS launchd are supported")
	}
	return Layout{Root: root, Home: home, OS: runtime.GOOS, Role: role}, err
}

// Service runs the service manager. Tests replace it.
var Service = func(ctx context.Context, name string, args ...string) error {
	out, err := exec.CommandContext(ctx, name, args...).CombinedOutput()
	if err != nil {
		return fmt.Errorf("%s %s: %w: %s", name, strings.Join(args, " "), err, strings.TrimSpace(string(out)))
	}
	return nil
}

// Setup is one role's installation: its node configuration and token.
type Setup struct {
	Layout
	Node  contract.NodeConfig
	Token string
}

func installCmd(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	const usage = "usage: myce install worker|queue [--dry-run] [options]"
	if len(args) == 0 || args[0] != "worker" && args[0] != "queue" {
		return errors.New(usage)
	}
	role := args[0]
	f := flag.NewFlagSet("install "+role, flag.ContinueOnError)
	f.SetOutput(stderr)
	dry := f.Bool("dry-run", false, "check and print the plan without changing anything")
	root := f.String("root", "", "install under this directory instead of / (tests and previews)")
	queue := f.String("queue", os.Getenv(contract.EnvQueue), "queue address")
	nas := f.String("nas", "", "the fleet NAS root, when this machine mounts one")
	n := contract.NodeConfig{Roles: []string{role}, Role: "node", FileRetention: 72 * time.Hour}
	if role == "queue" {
		f.StringVar(&n.Listen, "listen", "127.0.0.1:7331", "address the queue serves on")
		f.StringVar(&n.JoiningListen, "joining-listen", ":7332", "pinned TLS address other machines join and work through")
	} else {
		f.Float64Var(&n.ReserveGB, "reserve-host-memory-gb", 0, "host RAM the owner keeps for itself")
		f.StringVar(&n.Role, "role", "node", "node, services, or interactive (a shared host that lends a slice, MY-45, MY-62)")
		f.Float64Var(&n.SliceGB, "slice-gb", 0, "interactive host: the RAM slice it lends")
		f.StringVar(&n.Slice, "cgroup-slice", "", "Linux: the worker's delegated cgroup v2 slice")
		f.BoolVar(&n.Personal, "personal", false, "the owner's own machine (detected from a laptop chassis)")
		f.Func("native-read-root", "folder native jobs may read (repeat)", func(v string) error { n.ReadRoots = append(n.ReadRoots, v); return nil })
		f.Func("native-exec-root", "folder native jobs may read and execute (repeat)", func(v string) error { n.ExecRoots = append(n.ExecRoots, v); return nil })
	}
	if err := f.Parse(args[1:]); err != nil {
		return err
	}
	if f.NArg() != 0 {
		return errors.New("unexpected install arguments")
	}
	l, err := localLayout(*root, role)
	if err != nil {
		return err
	}
	token := os.Getenv(contract.EnvToken)
	if token == "" {
		if old, err := os.ReadFile(l.TokenFile()); err == nil {
			token = strings.TrimSpace(string(old))
		}
	}
	if token == "" {
		return errors.New("install needs the fleet token in MYCE_TOKEN (or join with an invite line from myce invite)")
	}
	if role == "queue" {
		*queue = "http://" + n.Listen
	}
	if *queue == "" {
		return errors.New("install worker needs --queue or MYCE_QUEUE (or join with an invite line from myce invite)")
	}
	n.Queue, n.NASRoot = *queue, *nas
	n.Personal = n.Personal || !isSet(f, "personal") && laptop()
	s := Plan(l, n, token)
	if *dry {
		_, err := fmt.Fprint(stdout, s.Describe())
		return err
	}
	if err := s.Apply(ctx); err != nil {
		return err
	}
	_, err = fmt.Fprint(stdout, s.Describe())
	return err
}

// Plan completes a node configuration for the layout: the host ID it
// already had (or the hostname), and every path.
func Plan(l Layout, n contract.NodeConfig, token string) Setup {
	if old, err := client.ReadInstalled(l.Config()); err == nil && old.Host != "" {
		n.Host = old.Host
	}
	if n.Host == "" {
		n.Host, _ = os.Hostname()
	}
	n.TokenFile, n.StateRoot = l.TokenFile(), l.State()
	n.CacheRoot = filepath.Join(l.State(), "cache")
	if l.Role == "queue" {
		n.DB = filepath.Join(l.State(), "queue.db")
	}
	return Setup{Layout: l, Node: n, Token: token}
}

func (s Setup) Describe() string {
	return fmt.Sprintf("%s %s: queue %s\n  config %s\n  token  %s (0600)\n  binary %s\n  unit   %s\n",
		s.Role, s.Node.Host, s.Node.Queue, s.Config(), s.TokenFile(), s.Binary(), s.Unit())
}

// Apply writes the binary, token, configuration and unit, then (without a
// root override) loads the unit so the role starts now and at login.
func (s Setup) Apply(ctx context.Context) error {
	if err := os.MkdirAll(s.State(), 0o700); err != nil {
		return err
	}
	if err := writeFile(s.TokenFile(), []byte(s.Token+"\n"), 0o600); err != nil {
		return err
	}
	if err := copyBinary(s.Binary()); err != nil {
		return err
	}
	if err := writeJSON(s.Config(), s.Node); err != nil {
		return err
	}
	if err := writeFile(filepath.Join(s.State(), ".myce-format"), []byte(contract.StateFormat+"\n"), 0o600); err != nil {
		return err
	}
	if err := writeFile(s.Unit(), []byte(s.UnitText()), 0o644); err != nil {
		return err
	}
	return s.start(ctx)
}

// copyBinary puts this executable at dest, replacing it atomically.
func copyBinary(dest string) error {
	self, err := os.Executable()
	if err != nil {
		return err
	}
	if same, _ := filepath.EvalSymlinks(self); same == dest {
		return nil
	}
	data, err := os.ReadFile(self)
	if err != nil {
		return err
	}
	return writeFile(dest, data, 0o755)
}

func (s Setup) command() string {
	if s.Role == "queue" {
		return "queue"
	}
	return "join"
}

// UnitText is the systemd user unit or launchd agent for the role.
func (s Setup) UnitText() string {
	log := filepath.Join(filepath.Dir(s.Config()), "service.log")
	if s.OS == "linux" {
		extra := ""
		if s.Role == "worker" { // the worker owns attempt cgroups and its stop path
			extra = "Delegate=memory cpu\nKillMode=mixed\nTimeoutStopSec=45s\n"
		}
		return fmt.Sprintf("[Unit]\nDescription=Mycelium %s\nAfter=network-online.target\n\n[Service]\nExecStart=%q %s --config %q\nRestart=always\nRestartSec=1\n%s\n[Install]\nWantedBy=default.target\n",
			s.Role, s.Binary(), s.command(), s.Config(), extra)
	}
	esc := func(v string) string { return strings.NewReplacer("&", "&amp;", "<", "&lt;", ">", "&gt;").Replace(v) }
	return `<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0"><dict><key>Label</key><string>local.mycelium.` + s.Role + `</string><key>ProgramArguments</key><array><string>` +
		esc(s.Binary()) + `</string><string>` + s.command() + `</string><string>--config</string><string>` + esc(s.Config()) +
		`</string></array><key>RunAtLoad</key><true/><key>KeepAlive</key><true/><key>StandardOutPath</key><string>` + esc(log) +
		`</string><key>StandardErrorPath</key><string>` + esc(log) + "</string></dict></plist>\n"
}

func (s Setup) start(ctx context.Context) error {
	if s.Root != "" {
		return nil
	}
	if s.OS == "linux" {
		if err := Service(ctx, "systemctl", "--user", "daemon-reload"); err != nil {
			return err
		}
		return Service(ctx, "systemctl", "--user", "enable", "--now", "--no-block", filepath.Base(s.Unit()))
	}
	domain := fmt.Sprintf("gui/%d", os.Getuid())
	_ = Service(ctx, "launchctl", "bootout", domain+"/local.mycelium."+s.Role) // not loaded is fine
	return Service(ctx, "launchctl", "bootstrap", domain, s.Unit())
}

func (l Layout) stop(ctx context.Context) error {
	if l.Root != "" {
		return nil
	}
	if l.OS == "linux" {
		return Service(ctx, "systemctl", "--user", "disable", "--now", filepath.Base(l.Unit()))
	}
	return Service(ctx, "launchctl", "bootout", fmt.Sprintf("gui/%d/local.mycelium.%s", os.Getuid(), l.Role))
}

// uninstallCmd moves this machine's work off, stops its role and removes
// what install wrote.
func uninstallCmd(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	f := flag.NewFlagSet("uninstall", flag.ContinueOnError)
	f.SetOutput(stderr)
	now := f.Bool("now", false, "stop and restart non-resumable jobs elsewhere instead of waiting for them")
	root := f.String("root", "", "the root an install used")
	role := f.String("role", "worker", "worker or queue")
	if err := f.Parse(args); err != nil {
		return err
	}
	l, err := localLayout(*root, *role)
	if err != nil {
		return err
	}
	cfg, err := client.ReadInstalled(l.Config())
	if err != nil {
		return fmt.Errorf("nothing installed at %s: %w", l.Config(), err)
	}
	if *role == "worker" {
		c, err := client.FromInstalled(l.Config())
		if err == nil {
			_, err = c.Leave(ctx, cfg.Host, *now)
		}
		if err != nil {
			return fmt.Errorf("leave before uninstall: %w", err)
		}
	}
	if err := l.stop(ctx); err != nil {
		return err
	}
	if err := errors.Join(os.Remove(l.Unit()), os.RemoveAll(l.base())); err != nil {
		return err
	}
	_, err = fmt.Fprintf(stdout, "uninstalled %s %s\n", *role, cfg.Host)
	return err
}

// leaveCmd stops new work on a machine and moves its running work.
func leaveCmd(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	f := flag.NewFlagSet("leave", flag.ContinueOnError)
	f.SetOutput(stderr)
	name := f.String("name", "", "worker to stop lending (default: this machine)")
	now := f.Bool("now", false, "stop all running attempts")
	a := authorityFlags(f)
	if err := f.Parse(args); err != nil {
		return err
	}
	if f.NArg() != 0 {
		return errors.New("leave accepts flags only")
	}
	c, err := a.client()
	if err != nil {
		return err
	}
	if *name == "" {
		if cfg, err := client.ReadInstalled(a.config); err == nil {
			*name = cfg.Host
		} else {
			*name, _ = os.Hostname()
		}
	}
	waiting, err := c.Leave(ctx, *name, *now)
	if err != nil || !waiting {
		return err
	}
	fmt.Fprint(stdout, "A non-resumable job is running. Wait for it to finish, or stop and restart it? [wait/stop]: ")
	answer, err := bufio.NewReader(os.Stdin).ReadString('\n')
	if err != nil {
		return fmt.Errorf("worker is leaving and waiting for its job. Use --now to stop it: %w", err)
	}
	switch strings.TrimSpace(answer) {
	case "wait", "":
		return nil
	case "stop":
		_, err := c.Leave(ctx, *name, true)
		return err
	}
	return errors.New("expected wait or stop. Worker remains leaving and waiting")
}

type authority struct{ config, queue, token, joining string }

func authorityFlags(f *flag.FlagSet) *authority {
	a := new(authority)
	f.StringVar(&a.config, "config", "", "installed config (default: installed worker, then queue)")
	f.StringVar(&a.queue, "queue", os.Getenv(contract.EnvQueue), "queue address (default: installed config)")
	f.StringVar(&a.token, "token", "", "fleet token (prefer installed config or MYCE_TOKEN)")
	f.StringVar(&a.joining, "joining-file", os.Getenv(contract.EnvJoin), "private pinned joining authority")
	return a
}

func (a *authority) client() (*client.Client, error) {
	token := a.token
	if token == "" {
		token = os.Getenv(contract.EnvToken)
	}
	return client.Resolve(a.config, client.Config{Queue: a.queue, Token: token, JoiningFile: a.joining})
}

func isSet(f *flag.FlagSet, name string) bool {
	set := false
	f.Visit(func(o *flag.Flag) { set = set || o.Name == name })
	return set
}

// laptop reads the chassis: a laptop makes a personal machine (MY-65).
func laptop() bool {
	if runtime.GOOS == "darwin" {
		out, _ := exec.Command("sysctl", "-n", "hw.model").Output()
		return strings.Contains(string(out), "Book")
	}
	b, _ := os.ReadFile("/sys/class/dmi/id/chassis_type")
	switch strings.TrimSpace(string(b)) {
	case "8", "9", "10", "14", "31", "32":
		return true
	}
	return false
}
