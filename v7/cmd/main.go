// Command myce is Mycelium v7: one binary that is the CLI, the queue role
// (myce queue), the worker role (myce join) and myce dev.
package main

import (
	"cmp"
	"context"
	"crypto/tls"
	"errors"
	"flag"
	"fmt"
	"io"
	"math/rand/v2"
	"net"
	"net/http"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	goruntime "runtime"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	"mycelium/v7/api"
	"mycelium/v7/body"
	"mycelium/v7/cli"
	"mycelium/v7/client"
	"mycelium/v7/contract"
	"mycelium/v7/dev"
	"mycelium/v7/files"
	"mycelium/v7/follow"
	"mycelium/v7/install"
	"mycelium/v7/internal/startup"
	"mycelium/v7/machine"
	"mycelium/v7/probe"
	"mycelium/v7/runtime"
	"mycelium/v7/worker"
)

// version is this binary's release, set by the build (-X main.version).
var version = "dev"

const startupChecked = "startup checked\n"

func main() {
	body.Reexec()
	if body.IsGuest() {
		body.Guest(follow.InGuest)
		return
	}
	cli.Version, dev.Version, install.Version = version, version, version
	cli.StartupCheck = "1"
	runtime.Version = version
	if handled, err := platformCommand(os.Args[1:], os.Stdin, os.Stdout); handled {
		os.Exit(roleExit(os.Stderr, err))
	}
	runtime.RunChild() // an attempt's supervisor or launcher never returns from here
	dev.RunProbeChild()
	os.Exit(run(os.Args[1:], os.Stdin, os.Stdout, os.Stderr))
}

func run(args []string, stdin io.Reader, stdout, stderr io.Writer) int {
	if len(args) > 0 {
		switch {
		case len(args) > 1 && args[0] == "__check-start":
			var err error
			switch args[1] {
			case "queue":
				err = queueRole(args[2:], true)
			case "join":
				err = workerRole(args[2:], true)
			default:
				err = errors.New("expected queue or join")
			}
			if err == nil {
				fmt.Fprint(stdout, startupChecked)
			}
			return roleExit(stderr, err)
		case len(args) > 1 && args[0] == "queue" && args[1] == "restore-backup":
			if len(args) != 4 || !filepath.IsAbs(args[2]) || !filepath.IsAbs(args[3]) {
				return roleExit(stderr, errors.New("usage: myce queue restore-backup BACKUP STATE_DIR"))
			}
			ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
			defer stop()
			return roleExit(stderr, dev.RestoreQueueBackup(ctx, args[2], args[3], stdout))
		case len(args) > 1 && args[0] == "queue" && args[1] == "claim":
			if len(args) > 3 || len(args) == 3 && !filepath.IsAbs(args[2]) {
				return roleExit(stderr, errors.New("usage: myce queue claim [QUEUE_DB]"))
			}
			return roleExit(stderr, install.Claim(append(args, "")[2], stdout))
		case len(args) > 1 && args[0] == "queue" && (args[1] == "read" || args[1] == "copy"):
			ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
			defer stop()
			return roleExit(stderr, lookAtQueue(ctx, args[1], args[2:], stdout, stderr))
		case len(args) > 1 && args[0] == "queue" && args[1] == "check-storage":
			inventory := len(args) == 3 && args[2] == "--inventory"
			if len(args) != 2 && !inventory {
				return roleExit(stderr, errors.New("usage: myce queue check-storage [--inventory] < REPORT"))
			}
			return roleExit(stderr, files.CheckStorage(context.Background(), stdin, stdout, inventory))
		case len(args) > 1 && args[0] == "queue" && args[1] == "check-file-store":
			return roleExit(stderr, checkFileStore(args[2:], stdout, stderr))
		case len(args) > 1 && args[0] == "queue" && args[1] == "alerts":
			return roleExit(stderr, queueAlerts(args[2:], stdin, stdout))
		case args[0] == "queue":
			err := queueRole(args[1:], false)
			if errors.Is(err, errUpgraded) {
				err = reexec()
			}
			return roleExit(stderr, err)
		case args[0] == "join" && !install.Handles(args):
			return roleExit(stderr, workerRole(args[1:], false))
		case args[0] == follow.Command:
			return follow.Main(args[1:])
		case args[0] == "dev":
			return dev.Session(context.Background(), args[1:], stdin, stdout, stderr)
		case install.Handles(args):
			return install.Run(args, stdin, stdout, stderr)
		}
	}
	return cli.Main(args, stdin, stdout, stderr)
}

func queueAlerts(args []string, in io.Reader, out io.Writer) error {
	if len(args) != 1 || (args[0] != "set" && args[0] != "test" && args[0] != "off") {
		return errors.New("usage: myce queue alerts set < DESTINATION_FILE | test | off")
	}
	n, err := client.ReadInstalled(client.DefaultConfigs()[1])
	if err != nil || n.DB == "" {
		return errors.New("run this on the machine with the installed queue")
	}
	switch args[0] {
	case "off":
		return api.SetAlerts(n.DB, "")
	case "set":
		raw, err := io.ReadAll(io.LimitReader(in, 8193))
		address := strings.TrimSpace(string(raw))
		if err != nil || len(raw) > 8192 || address == "" || strings.ContainsAny(address, "\r\n") {
			return errors.New("supply one webhook URL or executable path on stdin")
		}
		return api.SetAlerts(n.DB, address)
	default:
		if err := api.TestAlerts(context.Background(), n.DB); err != nil {
			return err
		}
		fmt.Fprintln(out, "Destination accepted the test alert.")
		return nil
	}
}

func checkFileStore(args []string, stdout, stderr io.Writer) error {
	f := flag.NewFlagSet("queue check-file-store", flag.ContinueOnError)
	f.SetOutput(stderr)
	db := f.String("db", "", "absolute path of the destination queue database")
	candidate := f.String("candidate", "", "file store configuration to validate")
	if err := f.Parse(args); err != nil {
		return err
	}
	if !filepath.IsAbs(*db) || *candidate == "" || f.NArg() != 0 {
		return errors.New("usage: myce queue check-file-store --db ABSOLUTE_DB_PATH --candidate FILE")
	}
	if _, err := dev.ReadFileStoreCandidate(*db, *candidate); err != nil {
		return err
	}
	_, err := fmt.Fprintln(stdout, "file store configuration verified")
	return err
}

func roleExit(stderr io.Writer, err error) int {
	if err == nil || errors.Is(err, flag.ErrHelp) {
		return 0
	}
	fmt.Fprintln(stderr, "myce:", err)
	return 1
}

// node reads the installed configuration, its fleet token and its pin (set
// when the machine reaches the queue through the pinned endpoint). extra
// adds a role's own flags.
func node(args []string, name string, check bool, extra func(*flag.FlagSet)) (n contract.NodeConfig, token, pin string, err error) {
	f := flag.NewFlagSet(name, flag.ContinueOnError)
	config := f.String("config", "", "installed config (default: the installed "+name+")")
	if extra != nil {
		extra(f)
	}
	if err := f.Parse(args); err != nil {
		return contract.NodeConfig{}, "", "", err
	}
	if exe, err := executable(); !check && err == nil {
		// First, so the rule holds however this start ends.
		if err := install.KeepRunning(context.Background(), name, *config, exe); err != nil {
			fmt.Fprintf(os.Stderr, "myce %s: the service's restart rule is not updated: %v\n", name, err)
		}
	}
	err = readStartup(context.Background(), check, "the installed configuration", func() (err error) {
		if n, err = client.ReadInstalled(*config); err != nil {
			return err
		}
		if token, pin, err = client.Authority(n); err != nil {
			return fmt.Errorf("installed authority unreadable: %w", err)
		}
		return nil
	})
	return n, token, pin, err
}

// The candidate checks the same input once, without waiting or taking custody.
func readStartup(ctx context.Context, check bool, what string, read func() error) error {
	if check {
		return read()
	}
	return startup.Wait(ctx, what, read)
}

func checkStart(role string, args []string) func(context.Context, string) error {
	return func(ctx context.Context, candidate string) error {
		ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
		defer cancel()
		cmd := exec.CommandContext(ctx, candidate, append([]string{"__check-start", role}, args...)...)
		cmd.WaitDelay = time.Second
		out, err := cmd.Output()
		if err != nil {
			if ctx.Err() != nil {
				return fmt.Errorf("%s startup check: %w", role, ctx.Err())
			}
			var exit *exec.ExitError
			if errors.As(err, &exit) {
				detail := cmp.Or(strings.TrimSpace(string(exit.Stderr)), exit.Error())
				return fmt.Errorf("%s startup check: %s: %w", role, detail, worker.ErrReleaseRefused)
			}
			return fmt.Errorf("%s startup check: %w", role, err)
		}
		if string(out) != startupChecked {
			return fmt.Errorf("%s startup check: candidate did not confirm: %w", role, worker.ErrReleaseRefused)
		}
		return nil
	}
}

// errUpgraded: the queue's binary was replaced by the approved release;
// re-execute it once everything is closed.
var errUpgraded = errors.New("queue upgraded")

func executable() (string, error) {
	exe, err := os.Executable()
	if err != nil {
		return "", err
	}
	return filepath.EvalSymlinks(exe)
}

// binaryReplaced reports whether exe is no longer the file this process runs.
func binaryReplaced(exe string) func() bool {
	running := exe
	if goruntime.GOOS == "linux" {
		running = "/proc/self/exe" // the running image even after a rename over exe
	}
	image, err := os.Stat(running)
	return func() bool {
		installed, now := os.Stat(exe)
		return err == nil && now == nil && !os.SameFile(image, installed)
	}
}

// queueRole serves the queue: plain HTTP on Listen for this machine, and
// the pinned TLS endpoint on JoiningListen that other machines join and
// work through, announced over mDNS (discovery grants no trust). It runs
// the approved release first: it returns errUpgraded, before serving or
// after an approval, once that release's binary is in place.
func queueRole(args []string, check bool) error {
	var hook, debug string
	var allow []string
	n, token, pin, err := node(args, "queue", check, func(f *flag.FlagSet) {
		f.StringVar(&debug, "debug-listen", "", "loopback address that serves unauthenticated pprof (default: off)")
		f.StringVar(&hook, "health-hook", "", "executable that receives health alerts as JSON on stdin (run with --check at start; default: the installed health_hook)")
		f.Func("notify-allow", "host, address or CIDR a completion receiver may use besides public HTTPS (repeat; default: the installed notify_allow)", func(v string) error {
			allow = append(allow, v)
			return nil
		})
	})
	if err != nil {
		return err
	}
	root := filepath.Dir(n.DB)
	var cert tls.Certificate
	readIdentity := func() (err error) {
		cert, pin, err = install.LoadIdentity(install.IdentityPath(root))
		return err
	}
	if check {
		if err := readIdentity(); err != nil {
			return err
		}
		if _, err := dev.ReadFileStoreConfig(n.DB); err != nil {
			return err
		}
		db, err := os.Open(n.DB)
		if err != nil {
			return err
		}
		return db.Close()
	}
	unit := (install.Layout{OS: goruntime.GOOS, Role: "queue"}).Unit()
	if err := runtime.PreferQueueIO(filepath.Base(unit)); err != nil {
		fmt.Fprintf(os.Stderr, "queue: set control I/O weight: %v\n", err)
	}
	hook = cmp.Or(hook, n.HealthHook)
	if len(allow) == 0 {
		allow = n.NotifyAllow
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if debug != "" {
		srv, l, err := queueDebug(debug)
		if startup.Passing(err) {
			fmt.Fprintln(os.Stderr, "myce queue: running without the debug listener:", err)
		} else if err != nil {
			return err
		} else {
			defer srv.Close()
			go serveQueueDebug(srv, l, os.Stderr)
		}
	}
	if n.Unknown != "" {
		fmt.Fprintf(os.Stderr, "queue: config.json has a setting this release doesn't know, %s, so no job is rebuilt for another GPU until that is corrected or removed\n", n.Unknown)
	}
	if err = startup.Wait(ctx, "the queue's joining identity", readIdentity); err != nil {
		return err
	}
	exe, err := executable()
	if err != nil {
		return err
	}
	replaced := binaryReplaced(exe)
	cfg := dev.QueueConfig{DB: n.DB, Clock: contract.SystemClock{}, NASRoot: n.NASRoot, Hook: hook,
		API: api.Options{Token: token, Release: version, Local: &contract.CompactLocal{Queue: n.Queue, Host: n.Host}}}
	// Opening can check or rebuild the database first, and can wait for its
	// disk or for another machine that runs the queue. A crash at any point of
	// that is safe, so a stop does not wait.
	opened := context.AfterFunc(ctx, func() { os.Exit(0) })
	runs := make(chan struct{})
	go whileStandingBy(runs, replaced)
	var q *dev.QueueNode
	err = startup.Wait(ctx, "the queue's database and file store", func() (err error) {
		if cfg.FileStore, err = dev.ReadFileStoreConfig(n.DB); err != nil {
			return err
		}
		member, err := queueMember(n, token, cert, cfg.FileStore.SeatStore())
		if err != nil {
			return err
		}
		if cfg.Standby, cfg.Leaves = member, nil; !n.Standbys {
			cfg.Standby, cfg.Leaves = nil, member
		}
		at, err := dev.StandBy(ctx, cfg)
		if err != nil {
			return err
		}
		if n.Member { // as its home was set up when this machine last heard
			settings, err := homeSettings(n)
			if err != nil {
				return errors.Join(err, at.Release())
			}
			n.Use(settings)
			allow, cfg.FileStore = n.NotifyAllow, at.SharedStore(n.NASRoot, settings.Store)
			member.Package.Settings = settings
		}
		cfg.Retention, cfg.NotifyAllow, cfg.Planner, cfg.RebuildFor, cfg.RebuildOnly, cfg.Shadow = n.FileRetention, allow, n.Planner, n.RebuildFor, n.RebuildOnly, n.Shadow
		q, err = at.Open(cfg)
		return err
	})
	close(runs)
	if !opened() {
		select {} // the stop came first
	}
	if err != nil {
		return err
	}
	defer closeQueueRole(q.Close, os.Stderr)
	var upgraded atomic.Bool
	checkQueue := checkStart("queue", args)
	checkRelease := func(ctx context.Context, candidate string) error {
		if err := checkQueue(ctx, candidate); err != nil {
			return err
		}
		home, _ := os.UserHomeDir()
		worker := install.Layout{Home: home, OS: goruntime.GOOS, Role: "worker"}
		if _, err := os.Stat(worker.Config()); worker.Binary() == exe && !errors.Is(err, os.ErrNotExist) {
			return checkStart("join", []string{"--config", worker.Config()})(ctx, candidate)
		}
		return nil
	}
	self := &install.Self{Running: version, Exe: exe, Check: checkRelease, Restart: func() { upgraded.Store(true); stop() }}
	if restart, err := self.Converge(ctx, q.Queue); restart && err == nil {
		return errUpgraded
	} else if err != nil && ctx.Err() == nil {
		fmt.Fprintln(os.Stderr, "myce queue: approved release not installed:", err)
	}
	join, fleet := install.Handlers(q.Queue, pin, token, self) // they need the open queue
	o := cfg.API
	o.Fingerprint, o.Join, o.Fleet, o.Replaced = pin, join, fleet, replaced
	o.Attach, o.Attached = install.AttachHandler(q.Queue, pin, nil, q.Leaving), install.Attached(q.Queue)
	var joiningTLS *tls.Config
	if _, port, err := net.SplitHostPort(n.JoiningListen); err == nil {
		door := install.Door{}
		if door.Port, err = net.LookupPort("tcp", port); err != nil {
			return err
		}
		if joiningTLS, door.Key, err = install.ServeIdentity(cert); err != nil {
			return err
		}
		o.Line = install.LineHandler(q.Queue, door, exe, install.IdentityPath(root))
	}
	handler := q.HandlerWith(o)

	errs := make(chan error, 3)
	serve := func(l net.Listener) {
		srv := &http.Server{Handler: handler, ReadHeaderTimeout: 5 * time.Second}
		go func() { <-ctx.Done(); srv.Close() }()
		if err := srv.Serve(l); !errors.Is(err, http.ErrServerClosed) {
			errs <- err
		}
	}
	// Keep the API closed while either listener waits for the network.
	plain, err := listenQueue(ctx, n.Listen, net.Listen)
	if err != nil {
		return err
	}
	defer plain.Close()
	var joining net.Listener
	if n.JoiningListen != "" {
		joining, err = listenQueue(ctx, n.JoiningListen, net.Listen)
		if err != nil {
			return err
		}
	}
	q.StartServing()
	go serve(plain)
	if joining != nil {
		go serve(tls.NewListener(joining, joiningTLS))
	}
	q.Serving()
	if _, port, _ := net.SplitHostPort(n.Listen); port == "0" {
		fmt.Fprintln(os.Stderr, "myce queue: listening on", plain.Addr())
	}
	if joining != nil {
		identity := install.IdentityPath(root)
		if notice := install.HomeNotice(identity); notice != "" {
			fmt.Fprintln(os.Stderr, "myce queue:", notice)
		}
		defer install.Advertise(joining.Addr().(*net.TCPAddr).Port, pin, func() bool { return install.IsCopy(identity) })()
	}
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		errs <- q.Run(ctx)
	}()
	defer func() {
		stop()
		<-stopped
	}()
	var runErr error
	select {
	case <-ctx.Done():
		q.HandOver()
	case runErr = <-errs:
	}
	if upgraded.Load() {
		return errUpgraded
	}
	return runErr
}

func closeQueueRole(close func() error, stderr io.Writer) {
	if err := close(); err != nil {
		fmt.Fprintln(stderr, "myce queue: close:", err)
	}
}

// whileStandingBy starts the approved release here once the worker installed
// it: both run one binary. The members don't all do so at the same moment.
func whileStandingBy(runs <-chan struct{}, replaced func() bool) {
	for {
		select {
		case <-runs:
			return
		case <-time.After(10*time.Second + rand.N(20*time.Second)):
			if replaced() {
				if err := reexec(); err != nil {
					fmt.Fprintln(os.Stderr, "myce queue:", err)
				}
			}
		}
	}
}

// The service manager can start the queue before DHCP assigns its address, or
// while the process it replaces still holds the port.
func listenQueue(ctx context.Context, address string, listen func(string, string) (net.Listener, error)) (listener net.Listener, err error) {
	err = startup.Wait(ctx, "the queue's address "+address, func() (err error) {
		listener, err = listen("tcp", address)
		return err
	})
	return listener, err
}

// restartAfter starts the worker again a little after it failed, unless its
// owner switches it Off first.
func restartAfter(off <-chan os.Signal, err error) error {
	const pause = 15 * time.Second
	fmt.Fprintf(os.Stderr, "myce: %v. Starting again in %s.\n", err, pause)
	select {
	case <-off:
		return nil
	case <-time.After(pause):
		return reexec()
	}
}

// workerRole runs this machine's worker against the queue its install
// names, through the pinned TLS identity when one is installed. A release
// the queue names is fetched, verified and swapped in, and the worker
// re-executes itself in place (same process, same service), adopting the
// running attempts. It returns nil once the machine has left.
func workerRole(args []string, check bool) (err error) {
	var off <-chan os.Signal
	if !check {
		off = ownerSwitch() // first, so an early Off is never lost
		if err := runtime.ReapInheritedChildren(); err != nil {
			return fmt.Errorf("restore inherited child waits: %w", err)
		}
	}
	var flags *flag.FlagSet
	n, token, pin, err := node(args, "worker", check, func(f *flag.FlagSet) { flags = f })
	if err != nil {
		return err
	}
	configPath := flags.Lookup("config").Value.String()
	if !check && n.Personal && goruntime.GOOS == "darwin" {
		// launchd starts a personal Mac's worker again only after a crash, and
		// an error is a plain exit to it.
		defer func() {
			if err != nil {
				err = restartAfter(off, err)
			}
		}()
	}
	if !check {
		install.Started(configPath)
		n.Slice = runtime.WorkerSlice(n.Slice)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if !check && n.PersonalApp && goruntime.GOOS == "darwin" {
		// -s prevents idle system sleep on AC. Lid-close sleep still belongs
		// to macOS and goes through the ordinary sleep notice and move path.
		go func() {
			_ = exec.CommandContext(ctx, "/usr/bin/caffeinate", "-s", "-w", strconv.Itoa(os.Getpid())).Run()
		}()
	}
	hc := &http.Client{Transport: http.DefaultTransport}
	if pin != "" {
		hc.Transport = install.FollowQueue(configPath, n.Queue, pin)
	}
	var moved string
	if err := readStartup(ctx, check, "the record of this worker's queue", func() (err error) {
		moved, err = worker.MovedTo(n.StateRoot)
		return err
	}); err != nil {
		return err
	}
	if moved != "" {
		hc.Transport = client.OnlyQueue(moved, hc.Transport)
	}
	c, err := client.New(client.Config{Queue: n.Queue, Token: token, HTTP: hc})
	if err != nil || check {
		return err
	}
	exe, err := executable()
	if err != nil {
		return err
	}
	replaced := binaryReplaced(exe)
	upgrade := func(ctx context.Context, t contract.ReleaseTarget) error {
		return install.Upgrade(ctx, c, t, exe, checkStart("join", args))
	}
	binary, err := client.Identify(exe)
	if err != nil {
		return err
	}
	service := install.WorkerService(n, configPath, exe)
	go func() {
		if err := machine.KeepSilent(ctx); err != nil && ctx.Err() == nil {
			fmt.Fprintf(os.Stderr, "worker: sound can last until the next machine check: %v\n", err)
		}
	}()
	go install.HoldQueue(ctx, n, c, configPath)
	p := probe.Local(n)
	defer p.Close()
	return runPlatformWorker(ctx, dev.WorkerConfig{
		BinarySHA256: binary.SHA256, WorkerService: service,
		Node: n, API: c, WorkerTransfer: c, Transfer: files.NewTransfer(n.Queue, token, hc),
		Prober: p, Clock: contract.SystemClock{}, Version: version, Installed: true, Off: off, Upgrade: upgrade, Replaced: replaced, Ends: install.SwitchingOff, Final: func() bool { return n.Here || install.Ending(configPath) }, OnDisk: func(ctx context.Context) (string, error) { return install.ReportedVersion(ctx, exe) }, Restart: reexec,
		Storage: func() (float64, error) {
			n, err := client.ReadInstalled(configPath)
			return n.StorageGB, err
		}})
}
