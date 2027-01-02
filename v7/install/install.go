// Package install puts myce on a machine and takes it off again: install,
// uninstall, invite, join, leave and release. Install measures what it can
// and asks only for what it can't (the queue address and the fleet token).
// The token goes to a 0600 file and is never printed.
package install

import (
	"bufio"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"time"

	"mycelium/v7/client"
	"mycelium/v7/contract"
	"mycelium/v7/env"
	"mycelium/v7/files"
	"mycelium/v7/localfs"
	jobruntime "mycelium/v7/runtime"
	"mycelium/v7/store"
	"mycelium/v7/worker"
)

// Handles reports whether args name a command this package runs. Plain
// `myce join` (no --ticket) is the worker role, which v7/cmd runs.
func Handles(args []string) bool {
	if len(args) == 0 {
		return false
	}
	switch args[0] {
	case "install", "uninstall", "upgrade", "invite", "leave", "release", "personal", "dedicate", "attach", "detach", "allow-cache":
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
	return Run(args, os.Stdin, stdout, stderr)
}

func Run(args []string, stdin io.Reader, stdout, stderr io.Writer) int {
	if !Handles(args) {
		fmt.Fprintln(stderr, "usage: myce install|uninstall|attach|detach|upgrade|invite|join|leave|dedicate|release|allow-cache")
		return 2
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	commands := map[string]func(context.Context, []string, io.Writer, io.Writer) error{
		"install": installCmd, "uninstall": uninstallCmd, "upgrade": upgradeCmd, "invite": inviteCmd, "join": joinCmd, "leave": leaveCmd, "release": releaseCmd, "dedicate": dedicateCmd, "detach": detachCmd, "allow-cache": allowCacheCmd,
	}
	commands["attach"] = func(ctx context.Context, args []string, out, errOut io.Writer) error {
		return attachCmd(ctx, args, stdin, out, errOut)
	}
	commands["personal"] = func(ctx context.Context, args []string, out, errOut io.Writer) error {
		return personalCmd(ctx, args, stdin, out, errOut)
	}
	err := commands[args[0]](ctx, args[1:], stdout, stderr)
	if err == nil || errors.Is(err, flag.ErrHelp) {
		return 0
	}
	if ctx.Err() != nil && errors.Is(err, context.Canceled) {
		fmt.Fprintln(stderr, "Stopped.")
		return 130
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

func (l Layout) Config() string { return filepath.Join(l.base(), "config.json") }

// Binary is the one myce on a machine, shared by its roles and its CLI. It
// stays in the worker's folder because macOS remembers a Mac's Local Network
// approval by path.
func (l Layout) Binary() string {
	return filepath.Join(l.Root, l.Home, ".local", "share", "mycelium", "worker", "myce")
}

// Command is the link to Binary on the owner's PATH.
func (l Layout) Command() string { return filepath.Join(l.Root, l.Home, ".local", "bin", "myce") }

// Credentials and JoiningFile are the paths read by installed clients.
func (l Layout) Credentials() string { return filepath.Join(l.base(), "credentials.json") }
func (l Layout) JoiningFile() string { return filepath.Join(l.base(), "joining.json") }

// State is the installed role's state root.
func (l Layout) State() string { return filepath.Join(l.base(), "v7") }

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

// Setup is one role's installation: its node configuration, the fleet
// token and, for a machine that reaches the queue through its pinned
// endpoint, the pin.
type Setup struct {
	Layout
	Node       contract.NodeConfig
	Token, Pin string
	Identity   string // queue: the previous install's joining identity, carried over so existing pins keep matching
	priorSlice string // the installed worker's cgroup, even if this install changes it
}

func installCmd(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	const usage = "usage: myce install worker|queue [--dry-run] [options]"
	if len(args) == 0 || args[0] != "worker" && args[0] != "queue" {
		return errors.New(usage)
	}
	role := args[0]
	var root, queue, attachPrograms string
	var dry, serviceOnly, foreground bool
	// Settings the operator leaves out keep the value in n: the installed
	// configuration on a reinstall, else the default.
	parse := func(n *contract.NodeConfig) (*flag.FlagSet, error) {
		f := flag.NewFlagSet("install "+role, flag.ContinueOnError)
		f.SetOutput(stderr)
		f.BoolVar(&dry, "dry-run", false, "check and print the plan without changing anything")
		f.BoolVar(&serviceOnly, "service-only", false, "apply only the installed worker's generated service unit")
		f.BoolVar(&foreground, "foreground", false, "Linux: install settings for running in a terminal")
		f.StringVar(&root, "root", "", "install under this directory instead of / (tests and previews)")
		f.StringVar(&queue, "queue", os.Getenv(contract.EnvQueue), "queue address")
		list := func(dst *[]string, name, usage string) {
			set := false
			f.Func(name, usage, func(v string) error {
				if !set {
					*dst, set = nil, true
				}
				*dst = append(*dst, v)
				return nil
			})
		}
		f.StringVar(&n.NASRoot, "nas", n.NASRoot, "the fleet NAS root, when this machine mounts one")
		if role == "queue" {
			f.StringVar(&attachPrograms, "attach-programs", "", "folder of worker programs and checksums from scripts/build-hub.sh")
			f.StringVar(&n.Listen, "listen", cmpOr(n.Listen, "127.0.0.1:7331"), "address the queue serves on")
			f.StringVar(&n.JoiningListen, "joining-listen", cmpOr(n.JoiningListen, ":7332"), "pinned TLS address other machines join and work through")
			f.StringVar(&n.DB, "db", n.DB, "the queue database (default: the installed database or the role's state root)")
			f.StringVar(&n.HealthHook, "health-hook", n.HealthHook, "executable that receives health alerts")
			list(&n.NotifyAllow, "notify-allow", "hosts, addresses or CIDRs a completion receiver may use besides public HTTPS (comma-separated or repeat)")
		} else {
			f.Float64Var(&n.ReserveGB, "reserve-host-memory-gb", n.ReserveGB, "host RAM the owner keeps for itself")
			f.StringVar(&n.Role, "role", cmpOr(n.Role, "node"), "node, services, or interactive (a shared host that lends a slice)")
			f.StringVar(&n.StorageRole, "storage-role", n.StorageRole, "storage offers this machine's reservation for kept files; no-retained-data keeps job files only through attempt settlement and keeps none")
			f.Float64Var(&n.SliceGB, "slice-gb", n.SliceGB, "interactive host: the RAM slice it lends")
			f.Float64Var(&n.StorageGB, "storage-gb", n.StorageGB, storageUsage)
			f.StringVar(&n.StorageDisk, "storage-disk", n.StorageDisk, "an existing folder on another disk or a mounted share, lent only to keep the fleet's files (a NAS joins this way)")
			f.Float64Var(&n.StorageDiskGB, "storage-disk-gb", n.StorageDiskGB, "how much of the storage disk to lend, in GB")
			f.IntVar(&n.SetupPermits, "setup-permits", n.SetupPermits, "maximum concurrent staging and installs; background builds use what these leave (default: automatic)")
			f.Float64Var(&n.SliceCores, "slice-cores", n.SliceCores, "interactive host: the CPU cores it lends")
			f.StringVar(&n.Slice, "cgroup-slice", n.Slice, "Linux: the worker's delegated cgroup v2 slice")
			f.BoolVar(&n.Personal, "personal", n.Personal, "the owner's own machine (detected from a laptop chassis)")
			f.BoolVar(&n.LinuxGuests, "linux-guests", n.LinuxGuests, "Mac: run ARM Linux jobs in guests; ARM Linux: lend this machine's tools and environments to them")
			f.BoolVar(&n.MovesJobs, "moves-jobs", n.MovesJobs, "ARM Linux or Mac: start ordinary jobs so that they can move to another machine while they run, and carry on ones that did")
			f.BoolVar(&n.CopiesJobs, "copies-jobs", n.CopiesJobs, "Mac that moves jobs: also save copies of them while they run, so that losing this machine costs little")
			list(&n.ReadRoots, "native-read-root", "folder native jobs may read (repeat)")
			list(&n.ExecRoots, "native-exec-root", "folder native jobs may read and execute (repeat)")
		}
		if err := f.Parse(args[1:]); err != nil {
			return nil, err
		}
		if f.NArg() != 0 {
			return nil, errors.New("unexpected install arguments")
		}
		return f, nil
	}
	// The first pass only finds where the installed configuration is.
	f, err := parse(new(contract.NodeConfig))
	if err != nil {
		return err
	}
	l, err := localLayout(root, role)
	if err != nil {
		return err
	}
	if foreground {
		if l.OS != "linux" {
			return errors.New("--foreground is for Linux")
		}
		if _, err := os.Lstat(l.Unit()); !errors.Is(err, os.ErrNotExist) {
			if err != nil {
				return err
			}
			return errors.New("a Mycelium service is already installed for this role")
		}
	} else if err := l.checkServiceManager(ctx); err != nil {
		return err
	}
	if serviceOnly {
		var other []string
		f.Visit(func(flag *flag.Flag) {
			switch flag.Name {
			case "service-only", "dry-run", "root":
			default:
				other = append(other, "--"+flag.Name)
			}
		})
		if role != "worker" || len(other) != 0 {
			return errors.New("usage: myce install worker --service-only [--dry-run]")
		}
		return workerUnitCmd(ctx, l, dry, stdout)
	}
	prev, err := readPrevious(l.Config())
	if err != nil {
		return err
	}
	n := prev.NodeConfig
	n.Roles, n.Role, n.FileRetention = []string{role}, cmpOr(n.Role, "node"), 72*time.Hour
	if _, err := parse(&n); err != nil {
		return err
	}
	n.NotifyAllow = splitList(strings.Join(n.NotifyAllow, ","))
	// Every credential file an earlier install used stays hidden from jobs.
	for _, path := range []string{prev.Credentials, prev.JoiningFile} {
		if path != "" && !slices.Contains(n.Hidden, path) {
			n.Hidden = append(n.Hidden, path)
		}
	}
	if n.SetupPermits < 0 || isSet(f, "setup-permits") && n.SetupPermits == 0 {
		return errors.New("setup-permits must be positive")
	}
	if n.StorageRole != "" && n.StorageRole != contract.NoRetainedData && n.StorageRole != contract.StorageMachine {
		return errors.New("storage-role must be storage, no-retained-data or empty")
	}
	if (n.StorageDisk == "") != (n.StorageDiskGB <= 0) {
		return errors.New("storage-disk and storage-disk-gb go together")
	}
	if isSet(f, "storage-disk") && n.StorageDisk != "" {
		if dry {
			info, err := os.Stat(n.StorageDisk)
			if err != nil || !info.IsDir() {
				return errors.Join(err, errors.New("storage disk must be an existing folder"))
			}
		} else if err := files.PrepareDisk(n.StorageDisk); err != nil {
			return err
		}
	}
	token, pin := prev.authority()
	token = cmpOr(os.Getenv(contract.EnvToken), token)
	if token == "" && prev.Queue == "" {
		// A new hub makes its own token, and a worker on the hub reads it there.
		if role == "queue" {
			token = rand.Text()
		} else {
			hub := l
			hub.Role = "queue"
			installed, err := readPrevious(hub.Config())
			if err != nil {
				return err
			}
			token, _ = installed.authority()
			queue = cmpOr(queue, installed.Queue)
		}
	}
	if token == "" {
		return errors.New("this computer isn't connected to a hub yet. To add it to yours, run myce attach on the hub. To make this one the hub, run myce install queue first")
	}
	if role == "queue" {
		queue, pin = "http://"+n.Listen, ""
	}
	queue = cmpOr(queue, prev.Queue)
	if queue == "" {
		return errors.New("install worker needs --queue or MYCE_QUEUE. To add this computer to a hub you have, run myce attach on the hub")
	}
	if !strings.HasPrefix(queue, "https://") {
		pin = ""
	}
	n.Personal = role == "worker" && (n.Personal || !isSet(f, "personal") && laptop())
	// The service keeps the PATH it ran with (uv, pixi and npm live there),
	// and a Linux worker keeps r6.77's GPU library environment beside it.
	n.Path, n.UnitEnv = cmpOr(n.Path, os.Getenv("PATH")), ""
	if gpu := filepath.Join(filepath.Dir(l.Config()), "gpu.env"); role == "worker" && l.OS == "linux" {
		if _, err := os.Stat(gpu); err == nil {
			n.UnitEnv = gpu
		}
	}
	s, err := plan(l, n, prev)
	if err != nil {
		return err
	}
	s.Authorize(queue, token, pin)
	if role == "queue" {
		s.Identity = prev.identity()
	}
	if attachPrograms != "" {
		if err := s.installAttachPrograms(attachPrograms, dry); err != nil {
			return err
		}
	}
	if foreground && !isSet(f, "cgroup-slice") {
		s.Node.Slice = ""
	}
	description := s.Describe()
	if foreground {
		description = s.describe() + fmt.Sprintf("  run    %s %s --config %s\n", shellQuote(s.Binary()), s.command(), shellQuote(s.Config()))
	}
	if dry {
		if err := s.checkInstallIdle(ctx, foreground); err != nil {
			return err
		}
		_, err := fmt.Fprint(stdout, description)
		return err
	}
	if err := s.applyInstall(ctx, foreground); err != nil {
		return err
	}
	if l.Root == "" && !foreground {
		stayOn(ctx, stderr)
		if role == "worker" {
			adviseOOMD(ctx, stderr)
			adviseCache(ctx, stderr)
		}
	}
	_, err = fmt.Fprint(stdout, description)
	return err
}

type previous struct {
	contract.NodeConfig
	StateDir string `json:"state_dir"` // r6.77 configuration marker
}

const storageUsage = "disk the worker lends Mycelium, in GB; its caches, environments, inputs, models and attempt folders all live inside (default: the room above the disk floor)"

// fileSum is a file's SHA-256 and size.
func fileSum(path string) (string, int64, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", 0, err
	}
	defer f.Close()
	h := sha256.New()
	n, err := io.Copy(h, f)
	return hex.EncodeToString(h.Sum(nil)), n, err
}

// splitList is a comma-separated list's items.
func splitList(v string) []string {
	var out []string
	for _, item := range strings.Split(v, ",") {
		if item = strings.TrimSpace(item); item != "" {
			out = append(out, item)
		}
	}
	return out
}

func readPrevious(path string) (previous, error) {
	var p previous
	data, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return previous{}, nil
	}
	if err != nil {
		return previous{}, err
	}
	if err := json.Unmarshal(data, &p); err != nil {
		return previous{}, fmt.Errorf("read installed configuration: %w", err)
	}
	if p.StateDir != "" {
		return previous{}, errors.New("legacy_state_present: this installed configuration uses unsupported pre-v7 state")
	}
	return p, nil
}

func (p previous) identity() string {
	if p.DB == "" {
		return ""
	}
	return IdentityPath(filepath.Dir(p.DB))
}

func (p previous) authority() (token, pin string) {
	token, pin, _ = client.Authority(p.NodeConfig)
	return token, pin
}

// Plan completes the configuration for an install. A fresh worker gets
// a new machine ID even if a previous install used the same hostname.
func Plan(l Layout, n contract.NodeConfig) (Setup, error) {
	prev, err := readPrevious(l.Config())
	if err != nil {
		return Setup{}, err
	}
	return plan(l, n, prev)
}

func plan(l Layout, n contract.NodeConfig, prev previous) (Setup, error) {
	n.StateRoot = l.State()
	n.Host = cmpOr(prev.Host, n.Host)
	if l.Role == "worker" {
		// The app registers a machine while Off, before its first job.
		// A reinstall must keep that enrollment and leave startup to the owner.
		if prev.PersonalApp {
			n.PersonalApp, n.Personal = true, true
		}
		held, err := worker.HasCustodyLedger(n.StateRoot)
		if err != nil {
			return Setup{}, fmt.Errorf("inspect worker custody ledger: %w", err)
		}
		switch {
		case !held && !prev.PersonalApp:
			host, _ := os.Hostname()
			n.Host = cmpOr(host, "worker") + "-" + strings.ToLower(rand.Text()[:16])
		case n.Host == "":
			return Setup{}, errors.New("worker custody exists without a machine ID; restore the installed worker configuration")
		}
	}
	if n.Host == "" {
		n.Host, _ = os.Hostname()
	}
	n.CacheRoot = filepath.Join(l.State(), "cache")
	if l.Role == "queue" && n.DB == "" {
		n.DB = filepath.Join(l.State(), "queue.db")
	}
	if l.Role == "worker" && l.OS == "linux" && n.Slice == "" {
		// Attempts live in the worker unit's delegated cgroup, beside the
		// worker's own subgroup; KillMode=process keeps them across restarts.
		n.Slice = filepath.Base(l.Unit())
	}
	s := Setup{Layout: l, Node: n}
	if l.Role == "worker" {
		s.priorSlice = prev.Slice
	}
	return s, nil
}

// Authorize sets where the machine reaches the queue and its credential: a
// joining file when it reaches the queue through the pinned endpoint, else
// a credentials file.
func (s *Setup) Authorize(queue, token, pin string) {
	s.Node.Queue, s.Token, s.Pin = queue, token, pin
	s.Node.Credentials, s.Node.JoiningFile = s.Credentials(), ""
	if pin != "" {
		s.Node.Credentials, s.Node.JoiningFile = "", s.JoiningFile()
	}
}

func (s Setup) Describe() string {
	return s.describe() + fmt.Sprintf("  unit   %s\n", s.Unit())
}

func (s Setup) describe() string {
	return fmt.Sprintf("%s %s: queue %s\n  config %s\n  token  %s (0600)\n  binary %s\n",
		s.Role, s.Node.Host, s.Node.Queue, s.Config(), cmpOr(s.Node.JoiningFile, s.Node.Credentials), s.Binary())
}

// Apply writes the binary, credential, configuration and unit, then
// (without a root override) loads the unit so the role starts now. The
// queue claims its own state root when it opens it.
func (s Setup) Apply(ctx context.Context) error {
	return s.applyInstall(ctx, false)
}

func (s Setup) applyInstall(ctx context.Context, foreground bool) error {
	if s.Role == "worker" && s.Root == "" {
		unlock, err := s.lockWorkerInstall()
		if err != nil {
			return err
		}
		defer unlock()
		if err := s.checkInstallIdle(ctx, foreground); err != nil {
			return err
		}
	}
	return s.apply(ctx, foreground)
}

// apply assumes the caller holds the install lock for a worker service.
func (s Setup) apply(ctx context.Context, foreground bool) error {
	if err := ensureSelf(ctx, s.Binary()); err != nil {
		return err
	}
	if !s.Node.Here {
		if err := s.linkCommand(); err != nil {
			return err
		}
	}
	if err := os.MkdirAll(s.State(), 0o700); err != nil {
		return err
	}
	// Preserve the joining identity before writing the new config so a
	// retry can still find the certificate that clients pinned.
	if err := s.placeIdentity(); err != nil {
		return err
	}
	if err := s.writeAuthority(); err != nil {
		return err
	}
	if err := writeJSON(s.Config(), s.Node); err != nil || foreground {
		return err
	}
	return s.applyUnit(ctx)
}

func (s Setup) applyUnit(ctx context.Context) error {
	if s.OS == "darwin" {
		// launchd opens this before the process starts. Create it with the
		// right mode, without replacing or truncating an existing log.
		log := filepath.Join(s.base(), "service.log")
		f, err := os.OpenFile(log, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
		if err == nil {
			err = f.Close()
		} else if errors.Is(err, os.ErrExist) {
			err = nil
		}
		if err != nil {
			return err
		}
	}
	if err := writeFile(s.Unit(), []byte(s.UnitText()), 0o644); err != nil {
		return err
	}
	if _, err := s.writeKeepRunning(); err != nil {
		return err
	}
	return s.start(ctx)
}

// writeAuthority writes the joining file or the credentials file. A joining
// file that already says the same is left as it is (r6.77 keeps fields of
// its own there).
func (s Setup) writeAuthority() error {
	if s.Node.JoiningFile == "" {
		return writeFile(s.Node.Credentials, client.CredentialsText(s.Token, s.Node.Queue), 0o600)
	}
	j := client.Joining{Version: 1, Fingerprint: s.Pin, Token: s.Token, Address: s.Node.Queue}
	if old, err := client.ReadJoining(s.Node.JoiningFile); err == nil && old.Fingerprint == j.Fingerprint {
		if old.Token == j.Token && old.Address == j.Address {
			return nil
		}
		j.Others = old.Others
	}
	return writeJSON(s.Node.JoiningFile, j)
}

// placeIdentity gives the queue its joining identity in its state root:
// the one already there, else the previous database's, so the
// certificate existing pins name carries
// over, else a new one. Only the installer makes an identity; the queue
// refuses to start without one (LoadIdentity).
func (s Setup) placeIdentity() error {
	if s.Role != "queue" {
		return nil
	}
	dst := IdentityPath(filepath.Dir(s.Node.DB))
	if _, err := os.Stat(dst); err == nil || !errors.Is(err, os.ErrNotExist) {
		return err
	}
	data, err := os.ReadFile(cmpOr(s.Identity, dst))
	if errors.Is(err, os.ErrNotExist) {
		// The previous install never served its joining endpoint, so no
		// client holds a pin for it.
		if _, err = newIdentity(dst); err == nil {
			claim(dst) // a disk that can't tell copies apart is no reason to fail; the hub's log says so
		}
		return err
	}
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(dst), 0o700); err != nil {
		return err
	}
	if err := writeFile(dst, data, 0o600); err != nil {
		return err
	}
	if IsOriginal(s.Identity) { // the hub's folder moves here
		claim(dst)
	}
	return nil
}

// linkCommand puts myce on the owner's PATH. It leaves a file it did not
// make there alone.
func (l Layout) linkCommand() error {
	if st, err := os.Lstat(l.Command()); err == nil && st.Mode()&os.ModeSymlink == 0 {
		return nil
	}
	if err := os.MkdirAll(filepath.Dir(l.Command()), 0o755); err != nil {
		return err
	}
	next := l.Command() + ".next"
	os.Remove(next)
	if err := os.Symlink(l.Binary(), next); err != nil {
		return err
	}
	return os.Rename(next, l.Command())
}

func (s Setup) command() string {
	if s.Role == "queue" {
		return "queue"
	}
	return "join"
}

// UnitText is the systemd user unit or launchd agent for the role.
//
// A worker exits cleanly once it has left the fleet and holds nothing (myce
// leave, the menu-bar Off), and a clean exit keeps the service down until it
// is started again; anything else restarts it. An upgrade re-executes the
// worker in place, so it needs no restart from the service manager.
func (s Setup) UnitText() string {
	log := filepath.Join(filepath.Dir(s.Config()), "service.log")
	if s.OS == "linux" {
		extra := ""
		if s.Role == "worker" {
			// The worker runs in the unit's "worker" subgroup and puts each
			// attempt in a cgroup beside it. Stopping or restarting the worker
			// signals only the worker; attempts keep running for the next
			// worker process to adopt.
			extra = "Delegate=memory cpu io\nDelegateSubgroup=worker\nKillMode=process\nTimeoutStopSec=45s\n"
		}
		if s.Role == "queue" {
			// Weight, not a bandwidth cap, puts the queue's commits ahead of
			// workers sharing its disk. A cap parks the worker's dirty data in
			// throttled writeback, and on ext4 every journal commit, the
			// queue's fsyncs included, waits for it. Weights take effect where
			// the device has a proportional I/O controller (BFQ or io.cost).
			extra = fmt.Sprintf("IOWeight=%d\n", contract.ControlDiskWeight)
		}
		if s.Node.Path != "" {
			extra += "Environment=" + strings.ReplaceAll(strconv.Quote("PATH="+s.Node.Path), "%", "%%") + "\n"
		}
		if s.Node.UnitEnv != "" {
			extra += "EnvironmentFile=" + strings.ReplaceAll(s.Node.UnitEnv, "%", "%%") + "\n"
		}
		return fmt.Sprintf("[Unit]\nDescription=Mycelium %s\nAfter=network-online.target\n\n[Service]\nExecStart=%q %s --config %q\nRestart=on-failure\nRestartSec=1\n%s\n[Install]\nWantedBy=default.target\n",
			s.Role, s.Binary(), s.command(), s.Config(), extra)
	}
	// SuccessfulExit implies RunAtLoad. A personal machine, which its owner's
	// switch starts, doesn't start at login and restarts only after a crash.
	life := `<key>RunAtLoad</key><true/><key>KeepAlive</key><dict><key>SuccessfulExit</key><false/></dict>`
	if s.Node.Personal {
		life = `<key>KeepAlive</key><dict><key>Crashed</key><true/></dict>`
	}
	if s.Role == "worker" {
		life += `<key>ProcessType</key><string>Interactive</string>`
	}
	esc := func(v string) string { return strings.NewReplacer("&", "&amp;", "<", "&lt;", ">", "&gt;").Replace(v) }
	env := ""
	if s.Node.Path != "" {
		env = `<key>EnvironmentVariables</key><dict><key>PATH</key><string>` + esc(s.Node.Path) + `</string></dict>`
	}
	return `<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0"><dict><key>Label</key><string>local.mycelium.` + s.Role + `</string><key>ProgramArguments</key><array><string>` +
		esc(s.Binary()) + `</string><string>` + s.command() + `</string><string>--config</string><string>` + esc(s.Config()) +
		`</string></array>` + env + life + `<key>StandardOutPath</key><string>` + esc(log) +
		`</string><key>StandardErrorPath</key><string>` + esc(log) + "</string></dict></plist>\n"
}

func (s Setup) start(ctx context.Context) error {
	if s.Root != "" {
		return nil
	}
	unit := filepath.Base(s.Unit())
	if s.OS == "linux" {
		if s.Node.PersonalApp {
			return Service(ctx, "systemctl", "--user", "daemon-reload")
		}
		activate := []string{"restart", "--no-block", unit}
		if s.Role == "worker" {
			activate = []string{"start", unit}
		}
		for _, args := range [][]string{{"daemon-reload"}, {"enable", unit}, activate} {
			if err := Service(ctx, "systemctl", append([]string{"--user"}, args...)...); err != nil {
				return err
			}
		}
		return nil
	}
	domain := fmt.Sprintf("gui/%d", os.Getuid())
	_ = Service(ctx, "launchctl", "bootout", domain+"/local.mycelium."+s.Role) // not loaded is fine
	if err := Service(ctx, "launchctl", "bootstrap", domain, s.Unit()); err != nil {
		return err
	}
	if s.Node.PersonalApp {
		return nil
	}
	return Service(ctx, "launchctl", "kickstart", domain+"/local.mycelium."+s.Role) // a personal agent has no RunAtLoad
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
	now := f.Bool("now", false, "don't wait: restart non-resumable jobs elsewhere, and go without copying the files only this computer keeps")
	root := f.String("root", "", "the root an install used")
	role := f.String("role", "worker", "worker or queue")
	if err := f.Parse(args); err != nil {
		return err
	}
	l, err := localLayout(*root, *role)
	if err != nil {
		return err
	}
	if l.OS == "darwin" && l.Role == "worker" {
		if l.Root == "" {
			if err := l.requireMacWorkerOwner(os.Getuid(), os.Geteuid()); err != nil {
				return err
			}
		}
		unlock, err := (Setup{Layout: l}).lockWorkerInstall()
		if err != nil {
			return err
		}
		defer unlock()
	}
	cfg, err := client.ReadInstalled(l.Config())
	if err != nil {
		return fmt.Errorf("nothing installed at %s: %w", l.Config(), err)
	}
	drained := false
	if *role == "worker" {
		marker, _ := os.ReadFile(ending(l.Config()))
		drained = string(marker) == drainedCopies
	}
	if *role == "worker" && !drained {
		c, err := client.FromInstalled(l.Config())
		if err == nil {
			err = drain(ctx, c, cfg, *now, stdout)
		}
		if err != nil {
			return fmt.Errorf("leave before uninstall: %w", err)
		}
		drained = !*now
	}
	if err := l.end(ctx, drained); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if l.Role == "worker" && l.OS == "darwin" && l.Root == "" && !cfg.PersonalApp {
		if runner, ok := any(&jobruntime.Runner{}).(interface{ RemoveDarwinRetiredAccounts() error }); ok {
			if err := runner.RemoveDarwinRetiredAccounts(); err != nil {
				return fmt.Errorf("remove retired macOS job accounts: %w", err)
			}
		}
	}
	if *role == "worker" { // nobody is left here to end this computer's copy of the queue
		q := l
		q.Role = "queue"
		if own, err := readPrevious(q.Config()); err == nil && own.Member {
			if err := q.dropQueue(ctx, own.NodeConfig); err != nil {
				return err
			}
		}
	}
	if cfg.Attached {
		// The worker has stopped, so its credential has no more use.
		if err := l.takeBack(ctx); err != nil {
			fmt.Fprintln(stderr, detachHint(cfg.Host, err))
		}
	}
	if err := l.remove(ctx, cfg, true, stderr); err != nil {
		return macUninstallError(l, err)
	}
	if *role == "worker" && *root == "" {
		forgetCache(ctx, stderr)
	}
	_, err = fmt.Fprintf(stdout, "uninstalled %s %s\n", *role, cfg.Host)
	return err
}

func macUninstallError(l Layout, err error) error {
	var mount *localfs.MountBoundaryError
	if l.OS == "darwin" && errors.As(err, &mount) {
		return fmt.Errorf("%w. Eject the disk at %q or restart this Mac, then run uninstall again", err, mount.Path)
	}
	return err
}

var errWorkerBusy = errors.New("worker_install_busy: drain or leave the worker first, or wait for its jobs to finish and stop the worker")

// end stops the role's service for good, with whatever a worker still runs. A
// plain stop leaves jobs running for the next worker, and here none follows.
// A computer lent only while a command ran never had a service.
func (l Layout) end(ctx context.Context, drained bool) error {
	macWorker := l.OS == "darwin" && l.Role == "worker" && l.Root == ""
	_, unitErr := os.Lstat(l.Unit())
	if macWorker {
		if err := l.requireMacWorkerOwner(os.Getuid(), os.Geteuid()); err != nil {
			return err
		}
	} else if errors.Is(unitErr, os.ErrNotExist) {
		return nil
	}
	if l.Role != "worker" {
		err := l.stop(ctx)
		if err != nil && l.OS == "darwin" {
			unloaded, noSession := l.macServiceUnloaded(ctx)
			if unloaded || noSession {
				return nil
			}
		}
		return err
	}
	var marker []byte
	if drained {
		marker = []byte(drainedCopies)
	}
	if err := writeFile(ending(l.Config()), marker, 0o600); err != nil {
		return err
	}
	if !macWorker {
		defer os.Remove(ending(l.Config()))
	}
	// On a Mac, an interrupted bootout can stop the worker before its plist
	// is removed. Keep the marker until removal finishes or the worker starts.
	unitMissing := errors.Is(unitErr, os.ErrNotExist)
	if err := l.stopWorkerForRemoval(ctx, macWorker, unitMissing); err != nil {
		return err
	}
	if !macWorker {
		return nil
	}
	// The Mac's maintenance helper bootstraps a missing worker from this
	// plist. Remove it before touching state, then stop again in case the
	// helper loaded the service between the first stop and the unlink.
	removeErr := os.Remove(l.Unit())
	if removeErr != nil && !errors.Is(removeErr, os.ErrNotExist) {
		return fmt.Errorf("remove the stopped worker's LaunchAgent: %w", removeErr)
	}
	if err := localfs.SyncParent(l.Unit()); err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("persist removal of the stopped worker's LaunchAgent: %w", err)
	}
	if unitMissing && errors.Is(removeErr, os.ErrNotExist) {
		return nil
	}
	return l.stopWorkerForRemoval(ctx, true, true)
}

var checkQueueRemoval = localfs.CheckRemoveTree

func removeLinuxQueueState(path, lock string) error {
	if path == "" {
		return nil
	}
	err := checkQueueRemoval()
	if err == nil {
		return localfs.RemoveInstalledTree(path, lock)
	}
	if !errors.Is(err, syscall.ENOSYS) && !errors.Is(err, syscall.EPERM) {
		return err
	}
	// A queue can run without openat2. Recheck for mounts immediately
	// before using the previous uninstall path for its own stopped state.
	if err := localfs.CheckRemoveMounts(path); err != nil {
		return err
	}
	if _, err := os.Lstat(path); errors.Is(err, os.ErrNotExist) {
		return nil
	} else if err != nil {
		return err
	}
	dir, err := os.MkdirTemp(filepath.Dir(path), ".uninstall-")
	if err != nil {
		return err
	}
	err = os.Rename(path, filepath.Join(dir, "state"))
	return errors.Join(err, os.RemoveAll(dir))
}

func (l Layout) stopWorkerForRemoval(ctx context.Context, macWorker, unitMissing bool) error {
	s := Setup{Layout: l}
	checkIdle := s.checkWorkerIdle
	if err := l.stop(ctx); err != nil {
		if !macWorker {
			return err
		}
		unloaded, noSession := l.macServiceUnloaded(ctx)
		switch {
		case unloaded:
		case noSession && unitMissing:
			// No GUI session and no plist for a LaunchAgent. Still check
			// for foreground workers and live job trees.
			checkIdle = s.checkMacWorkerProcessesIdle
		default:
			return fmt.Errorf("could not confirm the worker stopped in its owner's launchd domain: %w. Log in as the worker account on this Mac's screen and retry", err)
		}
	}
	for started := time.Now(); ; {
		err := checkIdle(ctx)
		if !errors.Is(err, errWorkerBusy) {
			if err == nil && l.OS == "linux" && l.Root == "" {
				// It isn't loaded when this worker never ran.
				_ = Service(ctx, "systemctl", "--user", "stop", contract.JobsUnit(filepath.Base(l.Unit())))
			}
			return err
		}
		if time.Since(started) > 4*goodbye { // twice what the worker allows itself to say goodbye and end its jobs
			return errors.New("a job here hasn't stopped yet. Run this again in a moment")
		}
		if err := pause(ctx); err != nil {
			return err
		}
	}
}

func ending(config string) string { return config + ".ending" }

const drainedCopies = "copies-verified\n"

// Ending reports that the installed worker with this config is being taken out.
func Ending(config string) bool {
	_, err := os.Stat(ending(config))
	return err == nil
}

// Started clears what a removal that was cut short left behind: this worker is
// staying, so its jobs outlive it again.
func Started(config string) { os.Remove(ending(config)) }

// remove deletes what install wrote, never r6.77's state beside it (its
// database stays for rollback). binary: the shared myce goes too,
// unless the other role uses it.
func (l Layout) remove(ctx context.Context, cfg contract.NodeConfig, binary bool, personalReport io.Writer) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if cfg.StateRoot != "" && filepath.Clean(cfg.StateRoot) != l.State() {
		return errors.New("the installed state directory is outside its expected location")
	}
	if l.Role == "queue" {
		if err := localfs.CheckRemoveMounts(cfg.StateRoot); err != nil {
			return err
		}
	}
	var stateLock io.Closer
	var lockPath string
	var err error
	macWorker := l.OS == "darwin" && l.Role == "worker"
	personalMac := macWorker && cfg.PersonalApp
	switch {
	case l.Role == "queue" && cfg.DB != "":
		var claim *store.Claim
		claim, err = l.takeQueueForRemoval(ctx, cfg.DB)
		if claim != nil {
			stateLock, lockPath = claim, claim.File()+".lock"
		}
	case l.Role == "worker" && l.OS == "linux" && cfg.StateRoot != "":
		stateLock, err = worker.TakeCustody(cfg.StateRoot)
		lockPath = filepath.Join(cfg.StateRoot, worker.CustodyLockName)
	case macWorker && !personalMac && cfg.StateRoot != "":
		// A legacy state symlink is removed as a link. Only take custody
		// when removal will enter the directory.
		if info, statErr := os.Lstat(cfg.StateRoot); statErr != nil {
			err = statErr
		} else if info.IsDir() {
			stateLock, err = worker.TakeCustody(cfg.StateRoot)
		}
	}
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		if errors.Is(err, store.ErrInUse) {
			return fmt.Errorf("stop the queue before uninstalling: %w", err)
		}
		if localfs.LockBusy(err) {
			return errWorkerBusy
		}
		return err
	}
	if err == nil && stateLock != nil {
		defer stateLock.Close()
	}
	if l.Role == "worker" && l.OS == "linux" {
		if _, err := os.Lstat(l.Unit()); errors.Is(err, os.ErrNotExist) {
			runner := jobruntime.New(jobruntime.Config{Slice: cfg.Slice}).(interface{ Exited(contract.Custody) bool })
			idle, err := worker.AttemptTreesExited(cfg.StateRoot, runner)
			if err != nil {
				return err
			}
			if !idle {
				return errWorkerBusy
			}
		}
	}
	var errs []error
	installed := []string{l.keepRunningFile(), l.Unit(), l.Credentials(), l.JoiningFile(), filepath.Join(filepath.Dir(l.Config()), "service.log")}
	if l.Role == "worker" {
		installed = append(installed, filepath.Join(l.base(), enrolledMarker))
	}
	if macWorker && !personalMac {
		if cfg.StateRoot == l.State() {
			if err := env.DetachStoppedMacBuildVolumes(ctx, cfg.StateRoot); err != nil {
				return err
			}
		}
		// Keep the settings until a Mac can retry from a partial cleanup.
		if err := removeMacWorkerState(cfg.StateRoot); err != nil {
			return err
		}
	}
	if personalMac {
		if personalReport != nil {
			if err := l.uninstallPersonalData(ctx, cfg, personalReport); err != nil {
				return err
			}
		}
		if info, err := os.Lstat(l.State()); err == nil && info.Mode()&os.ModeSymlink != 0 {
			if err := os.Remove(l.State()); err != nil {
				return err
			}
		} else if err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
		installed = append(installed, l.personalDataRecord())
	}
	if l.Role == "queue" && l.OS == "linux" {
		if err := removeLinuxQueueState(cfg.StateRoot, lockPath); err != nil {
			return err
		}
	} else if !macWorker {
		if err := localfs.RemoveInstalledTree(cfg.StateRoot, lockPath); err != nil {
			return err
		}
	}
	other := l
	other.Role = map[string]string{"worker": "queue", "queue": "worker"}[l.Role]
	_, otherErr := os.Stat(other.Config())
	removeBinary := binary && errors.Is(otherErr, os.ErrNotExist)
	if removeBinary {
		installed = append(installed, l.Binary(), l.Binary()+".lock")
		if dest, err := os.Readlink(l.Command()); err == nil && dest == l.Binary() {
			installed = append(installed, l.Command())
		}
	}
	for _, path := range installed {
		if err := os.Remove(path); path != "" && err != nil && !errors.Is(err, os.ErrNotExist) {
			errs = append(errs, err)
		}
	}
	if err := errors.Join(errs...); err != nil {
		return err
	}
	if err := os.Remove(l.Config()); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if macWorker && l.Root == "" {
		if err := os.Remove(ending(l.Config())); err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
	}
	if removeBinary {
		_ = os.Remove(filepath.Join(filepath.Dir(l.Binary()), "install.lock"))
	}
	for _, dir := range []string{filepath.Dir(l.keepRunningFile()), filepath.Dir(l.Binary()), l.base(), filepath.Dir(l.base())} {
		os.Remove(dir) // only when nothing else is left in it
	}
	return nil
}

func (l Layout) takeQueueForRemoval(ctx context.Context, db string) (*store.Claim, error) {
	deadline := time.Now().Add(goodbye)
	for {
		claim, err := store.Take(db)
		// launchctl bootout can return before the queue closes its store.
		if l.OS != "darwin" || !errors.Is(err, store.ErrInUse) || !time.Now().Before(deadline) {
			return claim, err
		}
		if err := pause(ctx); err != nil {
			return nil, err
		}
	}
}

const waitingForJob = "waiting for the running non-resumable job to finish (to restart it elsewhere now, cancel this command and run myce uninstall --now)"

// drain waits until no file this machine keeps is the only copy (unless now),
// then leaves and waits until the queue holds no attempt from it: removing its state then
// loses nothing. The files go first, since a worker that has left stops.
func drain(ctx context.Context, c *client.Client, cfg contract.NodeConfig, now bool, stdout io.Writer) error {
	// A computer its owner detached, or the queue has forgotten, has already left.
	ended := func(err error) bool {
		var api *contract.APIError
		return cfg.Attached && removed(err) || errors.As(err, &api) && api.Code == contract.CodeMachineUnknown
	}
	// quick is for someone who won't wait for a queue that doesn't answer.
	quick := func() (context.Context, context.CancelFunc) {
		if now {
			return context.WithTimeout(ctx, goodbye)
		}
		return context.WithCancel(ctx)
	}
	kept, err := keeps(cfg)
	if err != nil && !now {
		return fmt.Errorf("can't inspect files this computer keeps: %w", err)
	}
	leaving := func() (left contract.LeavingReply, err error) {
		if kept {
			asked, cancel := quick()
			defer cancel()
			err = c.Call(asked, http.MethodPost, "/api/files/leaving", contract.Leaving{Machine: cfg.Host}, &left)
		}
		return left, err
	}
	started, said := time.Now(), false
	for kept && !now {
		left, err := leaving()
		if err != nil {
			return fmt.Errorf("can't tell whether the only copy of a file is here: %w. To go without those files: myce uninstall --now", err)
		}
		if left.Known && left.Only == 0 {
			break
		}
		if left.Known && !left.Present || !left.Known && time.Since(started) > 4*contract.IdlePeriod {
			return fmt.Errorf("files here may be the only copy, and this computer's worker isn't running to hand them over. Start it and run this again. To go without them: myce uninstall --now")
		}
		if left.Known && !said {
			said = true
			fmt.Fprintln(stdout, onlyCopies(left.Only)+" (to skip the wait, cancel this command and run myce uninstall --now)")
		}
		if err := pause(ctx); err != nil {
			return err
		}
	}
	asked, cancel := quick()
	defer cancel()
	waiting, err := c.Leave(asked, cfg.Host, now)
	var api *contract.APIError
	switch {
	case ended(err):
		return nil
	case err != nil && now && ctx.Err() == nil && (!errors.As(err, &api) || api.Status == 0):
		return nil // the queue is out of reach: it moves the work itself once this computer is silent
	case err != nil:
		return err
	}
	if waiting {
		fmt.Fprintln(stdout, waitingForJob)
	}
	for {
		var st contract.HostState
		if err := c.Call(ctx, http.MethodGet, "/api/hosts/"+url.PathEscape(cfg.Host)+"/maintenance", nil, &st); ended(err) {
			return nil
		} else if err != nil {
			return err
		}
		if len(st.Running) == 0 {
			return nil
		}
		if _, err := leaving(); err != nil && !ended(err) { // or its copies would count again
			return err
		}
		if err := pause(ctx); err != nil {
			return err
		}
	}
}

// keeps checks whether the worker has any of the queue's retained files.
func keeps(cfg contract.NodeConfig) (bool, error) {
	var inputs string
	if cfg.CacheRoot != "" {
		inputs = filepath.Join(cfg.CacheRoot, "inputs")
	}
	for _, root := range []string{inputs, cfg.StorageDisk} {
		if root == "" {
			continue
		}
		dir := filepath.Join(root, "kept")
		found, err := os.ReadDir(dir)
		if err != nil && !errors.Is(err, os.ErrNotExist) && !errors.Is(err, syscall.ENOTDIR) {
			return false, err
		}
		if len(found) > 0 {
			return true, nil
		}
	}
	return false, nil
}

func requireNoKept(cfg contract.NodeConfig) error {
	kept, err := keeps(cfg)
	if err != nil {
		return fmt.Errorf("can't inspect files this computer keeps: %w", err)
	}
	if kept {
		return errors.New("this computer still keeps files for its queue. Run myce uninstall before attaching again")
	}
	return nil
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

// laptop reads the chassis: a laptop makes a personal machine.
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
