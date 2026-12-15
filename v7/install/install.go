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
	"mycelium/v7/files"
	"mycelium/v7/worker"
)

// Handles reports whether args name a command this package runs. Plain
// `myce join` (no --ticket) is the worker role, which v7/cmd runs.
func Handles(args []string) bool {
	if len(args) == 0 {
		return false
	}
	switch args[0] {
	case "install", "uninstall", "invite", "leave", "release", "personal":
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
		fmt.Fprintln(stderr, "usage: myce install|uninstall|invite|join|leave|release")
		return 2
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	commands := map[string]func(context.Context, []string, io.Writer, io.Writer) error{
		"install": installCmd, "uninstall": uninstallCmd, "invite": inviteCmd, "join": joinCmd, "leave": leaveCmd, "release": releaseCmd,
	}
	commands["personal"] = func(ctx context.Context, args []string, out, errOut io.Writer) error {
		return personalCmd(ctx, args, stdin, out, errOut)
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

func (l Layout) Config() string { return filepath.Join(l.base(), "config.json") }
func (l Layout) Binary() string { return filepath.Join(l.base(), "myce") }

// Credentials and JoiningFile keep r6.77's paths and formats: the cutover
// swaps the install in place and consumers keep reading them unchanged.
func (l Layout) Credentials() string { return filepath.Join(l.base(), "credentials.json") }
func (l Layout) JoiningFile() string { return filepath.Join(l.base(), "joining.json") }

// State is v7's own state root. r6.77 keeps its state (the queue's database
// included) in "state" beside it, untouched until the rollback window closes.
func (l Layout) State() string { return filepath.Join(l.base(), "v7") }

// Unit keeps r6.77's unit names, so the cutover replaces units in place.
func (l Layout) Unit() string {
	if l.OS == "linux" {
		return filepath.Join(l.Root, l.Home, ".config", "systemd", "user", "myce-"+l.Role+".service")
	}
	return filepath.Join(l.Root, l.Home, "Library", "LaunchAgents", "local.mycelium."+l.Role+".plist")
}

// DropIns is the systemd drop-in folder of r6.77's unit of the same name,
// where the operator set the queue's environment. Only Linux has one; the
// path is the same on every OS so a missing folder simply carries nothing.
func (l Layout) DropIns() string {
	return filepath.Join(l.Root, l.Home, ".config", "systemd", "user", "myce-"+l.Role+".service.d")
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
	f := flag.NewFlagSet("install "+role, flag.ContinueOnError)
	f.SetOutput(stderr)
	dry := f.Bool("dry-run", false, "check and print the plan without changing anything")
	root := f.String("root", "", "install under this directory instead of / (tests and previews)")
	queue := f.String("queue", os.Getenv(contract.EnvQueue), "queue address")
	n := contract.NodeConfig{Roles: []string{role}, Role: "node", FileRetention: 72 * time.Hour}
	f.StringVar(&n.NASRoot, "nas", "", "the fleet NAS root, when this machine mounts one")
	if role == "queue" {
		f.StringVar(&n.Listen, "listen", "127.0.0.1:7331", "address the queue serves on")
		f.StringVar(&n.JoiningListen, "joining-listen", ":7332", "pinned TLS address other machines join and work through")
		f.StringVar(&n.DB, "db", "", "the queue database: an imported r6.77 state's queue.db (default: the role's v7 state root)")
		f.StringVar(&n.HealthHook, "health-hook", "", "executable that receives health alerts (default: the previous install's, r6.77's MYCE_HEALTH_NOTIFY included)")
		f.Func("notify-allow", "host, address or CIDR a completion receiver may use besides public HTTPS (repeat; default: the previous install's, r6.77's MYCE_NOTIFY_ALLOW included)", func(v string) error {
			n.NotifyAllow = append(n.NotifyAllow, splitList(v)...)
			return nil
		})
	} else {
		f.Float64Var(&n.ReserveGB, "reserve-host-memory-gb", 0, "host RAM the owner keeps for itself")
		f.StringVar(&n.Role, "role", "node", "node, services, or interactive (a shared host that lends a slice, MY-45, MY-62)")
		f.StringVar(&n.StorageRole, "storage-role", "", "storage prefers this machine for the fleet's kept files; no-retained-data keeps job files only through attempt settlement and keeps none")
		f.Float64Var(&n.SliceGB, "slice-gb", 0, "interactive host: the RAM slice it lends")
		f.Float64Var(&n.StorageGB, "storage-gb", 0, storageUsage)
		f.StringVar(&n.StorageDisk, "storage-disk", "", "an existing folder on another disk or a mounted share, lent only to keep the fleet's files (a NAS joins this way)")
		f.Float64Var(&n.StorageDiskGB, "storage-disk-gb", 0, "how much of the storage disk to lend, in GB")
		f.IntVar(&n.SetupPermits, "setup-permits", 0, "maximum concurrent staging, installs and background builds (default 2)")
		f.Float64Var(&n.SliceCores, "slice-cores", 0, "interactive host: the CPU cores it lends")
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
	prev := readPrevious(l.Config())
	if role == "queue" {
		prev.HealthHook = cmpOr(prev.HealthHook, dropInEnv(l.DropIns(), "MYCE_HEALTH_NOTIFY"))
		if len(prev.NotifyAllow) == 0 {
			prev.NotifyAllow = splitList(dropInEnv(l.DropIns(), "MYCE_NOTIFY_ALLOW"))
		}
	}
	prev.carry(&n, func(name string) bool { return isSet(f, name) })
	if n.SetupPermits < 0 || isSet(f, "setup-permits") && n.SetupPermits == 0 {
		return errors.New("setup-permits must be positive")
	}
	if n.StorageRole != "" && n.StorageRole != contract.NoRetainedData && n.StorageRole != contract.StorageMachine {
		return errors.New("storage-role must be storage, no-retained-data or empty for automatic selection")
	}
	if (n.StorageDisk == "") != (n.StorageDiskGB <= 0) {
		return errors.New("storage-disk and storage-disk-gb go together")
	}
	if isSet(f, "storage-disk") && n.StorageDisk != "" {
		if err := files.PrepareDisk(n.StorageDisk); err != nil {
			return err
		}
	}
	token, pin := prev.authority()
	token = cmpOr(os.Getenv(contract.EnvToken), token)
	if token == "" {
		return errors.New("install needs the fleet token in MYCE_TOKEN (or join with an invite line from myce invite)")
	}
	if role == "queue" {
		*queue, pin = "http://"+n.Listen, ""
	}
	*queue = cmpOr(*queue, prev.Queue)
	if *queue == "" {
		return errors.New("install worker needs --queue or MYCE_QUEUE (or join with an invite line from myce invite)")
	}
	if !strings.HasPrefix(*queue, "https://") {
		pin = ""
	}
	if role == "queue" && n.DB == "" && !prev.legacy {
		n.DB = prev.DB // a reinstall keeps the database it serves
	}
	n.Personal = n.Personal || !isSet(f, "personal") && (prev.Personal || laptop())
	// The service keeps the PATH it ran with (uv, pixi and npm live there),
	// and a Linux worker keeps r6.77's GPU library environment beside it.
	n.Path = cmpOr(prev.Path, os.Getenv("PATH"))
	if gpu := filepath.Join(filepath.Dir(l.Config()), "gpu.env"); role == "worker" && l.OS == "linux" {
		if _, err := os.Stat(gpu); err == nil {
			n.UnitEnv = gpu
		}
	}
	s, err := Plan(l, n)
	if err != nil {
		return err
	}
	s.Authorize(*queue, token, pin)
	if role == "queue" && prev.legacy {
		// The r6.77 queue's work lives in its database; v7 starts only from a
		// finished, sealed import of it, never from an empty or partial one.
		if err := imported(s.Node.DB); err != nil {
			return fmt.Errorf("this machine runs an r6.77 queue: import its state into %s with the cutover import first (docs/v7/cutover.md), or pass --db with the sealed import: %w", s.Node.DB, err)
		}
	}
	if role == "queue" {
		s.Identity = prev.identity()
	}
	if *dry {
		if err := s.checkWorkerIdle(ctx); err != nil {
			return err
		}
		_, err := fmt.Fprint(stdout, s.Describe())
		return err
	}
	slice := isSet(f, "slice-gb") && isSet(f, "slice-cores")
	if role == "worker" && prev.legacy && (!isSet(f, "role") || s.Node.Role == "interactive" && !slice) {
		// r6.77 kept a machine's role and a shared host's lending allowances
		// on the queue; the import carries them.
		st, err := queueHost(ctx, s.Node.Queue, token, pin, s.Node.Host)
		if err != nil {
			return fmt.Errorf("read this machine's role from the queue: %w", err)
		}
		st.carry(&s.Node, func(name string) bool { return isSet(f, name) })
	}
	if err := s.Apply(ctx); err != nil {
		return err
	}
	_, err = fmt.Fprint(stdout, s.Describe())
	return err
}

// previous is what an earlier install left at the config path: a v7
// NodeConfig or r6.77's service config. Shared keys mean the same in both;
// the r6.77-only keys are marked.
type previous struct {
	Host        string   `json:"host"`
	HostID      string   `json:"host_id"` // r6.77's host ID
	Queue       string   `json:"queue"`
	Credentials string   `json:"credentials"`
	Environment string   `json:"environment_file"` // r6.77: the operator's fleet environment file
	JoiningFile string   `json:"joining_file"`
	SecretRoot  string   `json:"secret_root"`                    // r6.77: worker-local secrets
	SharedPass  string   `json:"shared_authority_password_file"` // r6.77: shared queue authority password
	Hidden      []string `json:"hidden_credentials"`
	DB          string   `json:"db"`
	StateDir    string   `json:"state_dir"` // r6.77 only
	Personal    bool     `json:"personal"`
	PersonalApp bool     `json:"personal_app"`
	Path        string   `json:"path"`         // the service PATH, r6.77's included
	HealthHook  string   `json:"health_hook"`  // v7; r6.77's comes from its unit's drop-ins (dropInEnv)
	NotifyAllow []string `json:"notify_allow"` // v7; r6.77's comes from its unit's drop-ins (dropInEnv)

	// Settings carried into the new install unless a flag sets them.
	Listen        string   `json:"listen"`
	JoiningListen string   `json:"joining_listen"`   // v7
	Discovery     string   `json:"discovery_listen"` // r6.77: the saved TLS joining bind
	NASRoot       string   `json:"nas_root"`         // v7
	NAS           string   `json:"nas"`              // r6.77
	ReserveGB     float64  `json:"reserve_gb"`       // v7
	ReserveHostGB float64  `json:"reserve_host_memory_gb"`
	Role          string   `json:"role"` // v7: node|services|interactive; r6.77: the install role
	StorageRole   string   `json:"storage_role"`
	SliceGB       float64  `json:"slice_gb"`
	StorageGB     float64  `json:"storage_gb"` // v7
	StorageDisk   string   `json:"storage_disk"`
	StorageDiskGB float64  `json:"storage_disk_gb"`
	SetupPermits  int      `json:"setup_permits"`
	SliceCores    float64  `json:"slice_cores"`
	Slice         string   `json:"slice"` // v7: the delegated cgroup; r6.77: a systemd Slice=, not carried
	ReadRoots     []string `json:"native_read_roots"`
	ExecRoots     []string `json:"native_exec_roots"`    // v7
	ExecuteRoots  []string `json:"native_execute_roots"` // r6.77

	legacy bool
}

// An invite can change fleets. Carry the owner's storage policy and the
// storage it lends independently of settings such as the native roots
// granted to the previous fleet.
func (p previous) carryStorage(n *contract.NodeConfig, set func(string) bool) {
	if p.legacy {
		return
	}
	if !set("storage-role") && p.StorageRole != "" {
		n.StorageRole = p.StorageRole
	}
	if !set("storage-gb") && p.StorageGB != 0 {
		n.StorageGB = p.StorageGB
	}
	if !set("storage-disk") && !set("storage-disk-gb") {
		n.StorageDisk, n.StorageDiskGB = p.StorageDisk, p.StorageDiskGB
	}
}

// carry fills every setting the previous install had and no flag set, so an
// in-place install (an r6.77 swap or a v7 reinstall) keeps the listeners
// pinned clients reach, the NAS root carried jobs stage from, the owner's
// memory reserve, native roots and the machine's role. It also keeps every
// credential file the previous install used hidden from jobs.
func (p previous) carry(n *contract.NodeConfig, set func(string) bool) {
	keep := func(flag string, dst *string, v string) {
		if !set(flag) && v != "" {
			*dst = v
		}
	}
	keepGB := func(flag string, dst *float64, v float64) {
		if !set(flag) && v != 0 {
			*dst = v
		}
	}
	keepList := func(flag string, dst *[]string, v []string) {
		if !set(flag) && len(v) > 0 {
			*dst = v
		}
	}
	keep("nas", &n.NASRoot, cmpOr(p.NASRoot, p.NAS))
	if n.Roles[0] == "queue" {
		keep("listen", &n.Listen, p.Listen)
		keep("joining-listen", &n.JoiningListen, cmpOr(p.JoiningListen, p.Discovery))
		keep("health-hook", &n.HealthHook, p.HealthHook)
		keepList("notify-allow", &n.NotifyAllow, p.NotifyAllow)
	} else {
		keepGB("reserve-host-memory-gb", &n.ReserveGB, max(p.ReserveGB, p.ReserveHostGB))
		keepList("native-read-root", &n.ReadRoots, p.ReadRoots)
		keepList("native-exec-root", &n.ExecRoots, append(p.ExecRoots, p.ExecuteRoots...))
		p.carryStorage(n, set)
		if !p.legacy {
			keep("role", &n.Role, p.Role)
			keepGB("slice-gb", &n.SliceGB, p.SliceGB)
			if !set("setup-permits") {
				n.SetupPermits = p.SetupPermits
			}
			keepGB("slice-cores", &n.SliceCores, p.SliceCores)
			keep("cgroup-slice", &n.Slice, p.Slice)
		}
	}
	for _, path := range append([]string{p.Credentials, p.Environment, p.JoiningFile, p.SecretRoot, p.SharedPass}, p.Hidden...) {
		if path != "" && !slices.Contains(n.Hidden, path) {
			n.Hidden = append(n.Hidden, path)
		}
	}
}

// queueHost is what the queue holds for host: r6.77's queue-assigned role
// and a shared host's lending allowances, which the cutover import carries.
// A machine the queue doesn't know has the default role.
func queueHost(ctx context.Context, queue, token, pin, host string) (queuedHost, error) {
	hc := &http.Client{Transport: http.DefaultTransport}
	if pin != "" {
		hc.Transport = contract.PinnedTransport(pin)
	}
	c, err := client.New(client.Config{Queue: queue, Token: token, HTTP: hc})
	if err != nil {
		return queuedHost{}, err
	}
	var st contract.HostState
	err = c.Call(ctx, http.MethodGet, "/api/hosts/"+url.PathEscape(host)+"/maintenance", nil, &st)
	var api *contract.APIError
	if errors.As(err, &api) && api.Status == http.StatusNotFound {
		return queuedHost{Role: "node"}, nil
	}
	if err != nil {
		return queuedHost{}, err
	}
	st.Role = cmpOr(st.Role, "node")
	return queuedHost(st), nil
}

const storageUsage = "disk the worker lends Mycelium, in GB; its caches, environments, inputs, models and attempt folders all live inside (default: the room above the disk floor)"

type queuedHost contract.HostState

// carry sets the role and, on an interactive host, the slice, unless a
// flag set them. An interactive host never lends more than its allowances.
func (h queuedHost) carry(n *contract.NodeConfig, set func(string) bool) {
	if !set("role") {
		n.Role = h.Role
	}
	if n.Role != "interactive" {
		return
	}
	if !set("slice-gb") {
		n.SliceGB = h.SliceGB
	}
	if !set("slice-cores") {
		n.SliceCores = h.SliceCores
	}
}

// imported checks the cutover import's evidence for db (cutover.Seal): it
// exists, names db's exact bytes, and every file it names is still in the
// store beside db with the content it was sealed with. A file damaged in
// place keeps its size, so each is hashed again: install re-reads the copied
// store once, about as long as the import's own file verification took.
func imported(db string) error {
	data, err := os.ReadFile(contract.ImportMarker(db))
	if err != nil {
		return fmt.Errorf("no sealed import: %w", err)
	}
	var e contract.ImportEvidence
	if err := json.Unmarshal(data, &e); err != nil {
		return fmt.Errorf("import evidence unreadable: %w", err)
	}
	sum, size, err := fileSum(db)
	if err != nil {
		return err
	}
	if size != e.DBSize || sum != e.DBSHA256 {
		return errors.New("the database is not the one the import sealed")
	}
	blobs := filepath.Join(filepath.Dir(db), "blobs")
	for _, f := range e.Files {
		if len(f.SHA256) < 2 || filepath.Base(f.SHA256) != f.SHA256 {
			return errors.New("import evidence unreadable: bad file name")
		}
		sum, size, err := fileSum(filepath.Join(blobs, f.SHA256[:2], f.SHA256))
		if err != nil || size != f.SizeBytes || sum != f.SHA256 {
			return fmt.Errorf("file %s the import sealed is missing or changed in %s", f.SHA256, blobs)
		}
	}
	return nil
}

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

// dropInEnv is the value r6.77's queue took from the environment variable
// name in its unit's drop-ins (dir/*.conf, read in systemd's order, the last
// assignment winning): its health hook (MYCE_HEALTH_NOTIFY) and completion
// receiver allow-list (MYCE_NOTIFY_ALLOW). It keeps that one assignment's
// value and drops every other variable unread, the fleet token's included.
func dropInEnv(dir, name string) string {
	name += "="
	confs, _ := filepath.Glob(filepath.Join(dir, "*.conf"))
	slices.Sort(confs)
	value := ""
	for _, conf := range confs {
		data, err := os.ReadFile(conf)
		if err != nil {
			continue
		}
		for _, line := range strings.Split(string(data), "\n") {
			v, ok := strings.CutPrefix(strings.TrimSpace(line), "Environment=")
			if !ok {
				continue
			}
			if strings.TrimSpace(v) == "" {
				value = "" // an empty Environment= resets the list
			}
			if w, ok := assigned(v, name); ok {
				value = w
			}
		}
	}
	return value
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

// assigned is the value an Environment= line v gives the variable named by
// prefix ("NAME="), the last such assignment winning. The line's words are
// separated by spaces, each optionally in double or single quotes; words
// assigning any other variable are skipped as they are read.
func assigned(v, prefix string) (value string, ok bool) {
	var word strings.Builder
	quote, in := rune(0), false
	end := func() {
		if in {
			if w, found := strings.CutPrefix(word.String(), prefix); found {
				value, ok = w, true
			}
		}
		word.Reset()
		in = false
	}
	for _, r := range v {
		switch {
		case quote != 0 && r == quote:
			quote = 0
		case quote == 0 && (r == '"' || r == '\''):
			quote, in = r, true
		case quote == 0 && (r == ' ' || r == '\t'):
			end()
		default:
			word.WriteRune(r)
			in = true
		}
	}
	end()
	return value, ok
}

func readPrevious(path string) previous {
	var p previous
	if data, err := os.ReadFile(path); err != nil || json.Unmarshal(data, &p) != nil {
		return previous{}
	}
	p.legacy = p.StateDir != "" // every r6.77 config names its state directory
	p.Host = cmpOr(p.Host, p.HostID)
	return p
}

// identity is where the previous queue install kept its joining identity:
// r6.77 beside its database, v7 in its database's state root.
func (p previous) identity() string {
	switch {
	case p.DB == "":
		return ""
	case p.legacy:
		return filepath.Join(p.DB+".joining", "identity.json")
	default:
		return IdentityPath(filepath.Dir(p.DB))
	}
}

// authority is the previous install's fleet token and pin, read where that
// install keeps them (r6.77's order: joining file, fleet environment file,
// credentials), so its credentials alone can drive an in-place swap.
func (p previous) authority() (token, pin string) {
	cfg := contract.NodeConfig{JoiningFile: p.JoiningFile, Credentials: p.Credentials}
	if p.JoiningFile == "" && p.Environment != "" {
		cfg.Credentials = p.Environment
	}
	token, pin, _ = client.Authority(cfg)
	return token, pin
}

// Plan completes the configuration for an install. A fresh worker gets
// a new machine ID even if a previous install used the same hostname.
func Plan(l Layout, n contract.NodeConfig) (Setup, error) {
	prev := readPrevious(l.Config())
	n.StateRoot = l.State()
	n.Host = cmpOr(prev.Host, n.Host)
	if l.Role == "worker" && !prev.legacy {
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
	if l.Role == "worker" && !prev.legacy {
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
	return fmt.Sprintf("%s %s: queue %s\n  config %s\n  token  %s (0600)\n  binary %s\n  unit   %s\n",
		s.Role, s.Node.Host, s.Node.Queue, s.Config(), cmpOr(s.Node.JoiningFile, s.Node.Credentials), s.Binary(), s.Unit())
}

// Apply writes the binary, credential, configuration and unit, then
// (without a root override) loads the unit so the role starts now. The
// queue claims its own state root when it opens it (MY-03).
func (s Setup) Apply(ctx context.Context) error {
	if s.Role == "worker" && s.Root == "" {
		unlock, err := s.lockWorkerInstall()
		if err != nil {
			return err
		}
		defer unlock()
		if err := s.checkWorkerIdle(ctx); err != nil {
			return err
		}
	}
	if err := os.MkdirAll(s.State(), 0o700); err != nil {
		return err
	}
	// The joining identity is in place before anything marks the role as
	// v7: a v7 config makes a rerun treat the role as installed, and an
	// identity lost there would change the pin every client holds.
	if err := s.placeIdentity(); err != nil {
		return err
	}
	if err := s.writeAuthority(); err != nil {
		return err
	}
	if err := copyBinary(s.Binary()); err != nil {
		return err
	}
	if err := writeJSON(s.Config(), s.Node); err != nil {
		return err
	}
	if err := writeFile(s.Unit(), []byte(s.UnitText()), 0o644); err != nil {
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
	if old, err := client.ReadJoining(s.Node.JoiningFile); err == nil && old == j {
		return nil
	}
	return writeJSON(s.Node.JoiningFile, j)
}

// placeIdentity gives the queue its joining identity in its state root:
// the one already there, else the previous install's (r6.77's or an
// earlier v7 database's), so the certificate existing pins name carries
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
		_, err = newIdentity(dst)
		return err
	}
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(dst), 0o700); err != nil {
		return err
	}
	return writeFile(dst, data, 0o600)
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
	if err := keepSigningIdentifier(dest, self); err != nil {
		return err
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
			// worker process to adopt (MY-55).
			extra = "Delegate=memory cpu io\nDelegateSubgroup=worker\nKillMode=process\nTimeoutStopSec=45s\n"
		}
		if s.Role == "queue" {
			// Weight, not a bandwidth cap, puts the queue's commits ahead of
			// workers sharing its disk. A cap parks the worker's dirty data in
			// throttled writeback, and on ext4 every journal commit, the
			// queue's fsyncs included, waits for it. Weights take effect where
			// the device has a proportional I/O controller (BFQ or io.cost).
			extra = "IOWeight=1000\n"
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
			err = drain(ctx, c, cfg.Host, *now, stdout)
		}
		if err != nil {
			return fmt.Errorf("leave before uninstall: %w", err)
		}
	}
	if err := l.stop(ctx); err != nil {
		return err
	}
	// Remove what install wrote, never r6.77's state beside it (its
	// database stays for rollback, MY-28).
	var errs []error
	for _, path := range []string{l.Unit(), l.Binary(), l.Config(), cfg.Credentials, cfg.JoiningFile, filepath.Join(filepath.Dir(l.Config()), "service.log")} {
		if err := os.Remove(path); path != "" && err != nil && !errors.Is(err, os.ErrNotExist) {
			errs = append(errs, err)
		}
	}
	errs = append(errs, os.RemoveAll(cfg.StateRoot))
	if err := errors.Join(errs...); err != nil {
		return err
	}
	os.Remove(l.base()) // only when nothing else is left in it
	_, err = fmt.Fprintf(stdout, "uninstalled %s %s\n", *role, cfg.Host)
	return err
}

// drain leaves and waits until the queue holds no attempt from this
// machine: every result and checkpoint it ran is accepted and released, so
// removing its state loses nothing.
func drain(ctx context.Context, c *client.Client, host string, now bool, stdout io.Writer) error {
	waiting, err := c.Leave(ctx, host, now)
	if err != nil {
		return err
	}
	if waiting {
		fmt.Fprintln(stdout, "waiting for the running non-resumable job to finish (uninstall --now stops it and restarts it elsewhere)")
	}
	for {
		var st contract.HostState
		if err := c.Call(ctx, http.MethodGet, "/api/hosts/"+url.PathEscape(host)+"/maintenance", nil, &st); err != nil {
			return err
		}
		if len(st.Running) == 0 {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Second):
		}
	}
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
