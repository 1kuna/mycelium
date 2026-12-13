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
	"net"
	"net/http"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	goruntime "runtime"
	"strconv"
	"strings"
	"syscall"
	"time"

	"mycelium/v7/api"
	"mycelium/v7/cli"
	"mycelium/v7/client"
	"mycelium/v7/contract"
	"mycelium/v7/dev"
	"mycelium/v7/files"
	"mycelium/v7/install"
	"mycelium/v7/probe"
	"mycelium/v7/runtime"
)

// version is this binary's release, set by the build (-X main.version).
var version = "dev"

func main() {
	cli.Version, dev.Version, install.Version = version, version, version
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
		case len(args) > 1 && args[0] == "queue" && args[1] == "check-storage":
			inventory := len(args) == 3 && args[2] == "--inventory"
			if len(args) != 2 && !inventory {
				return roleExit(stderr, errors.New("usage: myce queue check-storage [--inventory] < REPORT"))
			}
			return roleExit(stderr, files.CheckStorage(context.Background(), stdin, stdout, inventory))
		case len(args) > 1 && args[0] == "queue" && args[1] == "check-file-store":
			return roleExit(stderr, checkFileStore(args[2:], stdout, stderr))
		case args[0] == "queue":
			return roleExit(stderr, queueRole(args[1:]))
		case args[0] == "join" && !install.Handles(args):
			return roleExit(stderr, workerRole(args[1:]))
		case args[0] == "dev":
			return dev.Session(context.Background(), args[1:], stdin, stdout, stderr)
		case install.Handles(args):
			return install.Run(args, stdin, stdout, stderr)
		}
	}
	return cli.Main(args, stdin, stdout, stderr)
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
func node(args []string, name string, extra func(*flag.FlagSet)) (contract.NodeConfig, string, string, error) {
	f := flag.NewFlagSet(name, flag.ContinueOnError)
	config := f.String("config", "", "installed config (default: the installed "+name+")")
	if extra != nil {
		extra(f)
	}
	if err := f.Parse(args); err != nil {
		return contract.NodeConfig{}, "", "", err
	}
	n, err := client.ReadInstalled(*config)
	if err != nil {
		return n, "", "", err
	}
	token, pin, err := client.Authority(n)
	if err != nil {
		return n, "", "", fmt.Errorf("installed authority unreadable: %w", err)
	}
	return n, token, pin, nil
}

func executable() (string, error) {
	exe, err := os.Executable()
	if err != nil {
		return "", err
	}
	return filepath.EvalSymlinks(exe)
}

// queueRole serves the queue: plain HTTP on Listen for this machine, and
// the pinned TLS endpoint on JoiningListen that other machines join and
// work through, announced over mDNS (discovery grants no trust). It runs
// the approved release first. During handoff the kernel holds new connections
// on the same two listening sockets until the new queue can serve them.
func queueRole(args []string) error {
	var hook string
	var allow []string
	n, token, _, err := node(args, "queue", func(f *flag.FlagSet) {
		f.StringVar(&hook, "health-hook", "", "executable that receives health alerts as JSON on stdin (run with --check at start; default: the installed health_hook)")
		f.Func("notify-allow", "host, address or CIDR a completion receiver may use besides public HTTPS (repeat; default: the installed notify_allow)", func(v string) error {
			allow = append(allow, v)
			return nil
		})
	})
	if err != nil {
		return err
	}
	hook = cmp.Or(hook, n.HealthHook)
	if len(allow) == 0 {
		allow = n.NotifyAllow
	}
	exe, err := executable()
	if err != nil {
		return err
	}
	sockets, err := queueFiles(n.Listen, n.JoiningListen)
	if err != nil || len(sockets.files) == 0 {
		return err
	}
	defer sockets.close()
	if sockets.mode == candidate {
		exe, _ = strings.CutSuffix(exe, ".pending")
	}
	fileStore, err := dev.ReadFileStoreConfig(n.DB)
	if err != nil {
		return err
	}
	cfg := dev.QueueConfig{DB: n.DB, FileStore: fileStore, Clock: contract.SystemClock{}, Retention: n.FileRetention, NASRoot: n.NASRoot, Hook: hook, NotifyAllow: allow,
		API: api.Options{Token: token, Release: version, Local: &contract.CompactLocal{Queue: n.Queue, Host: n.Host}}}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	action, err := sockets.serveQueue(ctx, cfg, exe)
	if err != nil || action == 0 || ctx.Err() != nil {
		return err
	}
	if sockets.report != nil {
		_, err := sockets.report.Write([]byte{action})
		return err
	}
	if action == legacy {
		sockets.close()
		return reexec()
	}
	return sockets.supervise(ctx, exe, os.Args[1:])
}

// serveQueue returns an upgrade request only after all responses and the DB
// are closed. The service's copies of the TCP sockets remain open.
func (s queueSockets) serveQueue(ctx context.Context, cfg dev.QueueConfig, exe string) (action byte, err error) {
	q, err := dev.NewQueue(cfg)
	if err != nil {
		return 0, err
	}
	defer func() { err = errors.Join(err, q.Close()) }()
	cert, pin, err := install.LoadIdentity(install.IdentityPath(filepath.Dir(cfg.DB)))
	if err != nil {
		return 0, err
	}
	upgrade := make(chan struct{}, 1)
	self := &install.Self{Running: version, Exe: exe, Candidate: s.mode == candidate, Restart: func() { upgrade <- struct{}{} }}
	if s.mode == resume {
		if err := install.WithholdRelease(ctx, q.Queue); err != nil {
			return 0, err
		}
	} else if restart, err := self.Converge(ctx, q.Queue); err != nil {
		if self.Candidate {
			return 0, err
		}
		fmt.Fprintln(os.Stderr, "myce queue: approved release not installed:", err)
	} else if restart {
		return upgradeAction(self), nil
	}

	o := cfg.API
	o.Fingerprint = pin
	o.Join, o.Fleet = install.Handlers(q.Queue, pin, o.Token, self)
	handler := q.HandlerWith(o)
	listeners, err := s.listeners()
	if err != nil {
		return 0, err
	}
	if s.report != nil {
		if err := confirmQueue(s.report, os.Stdin); err != nil {
			for _, l := range listeners {
				l.Close()
			}
			return 0, err
		}
	}
	if len(listeners) == 2 {
		if stop, err := install.Advertise(listeners[1].Addr().(*net.TCPAddr).Port, pin); err == nil {
			defer stop()
		} else {
			fmt.Fprintln(os.Stderr, "myce queue: mDNS announcement unavailable:", err)
		}
	}
	q.Queue.StartServing()
	ctx, cancel := context.WithCancel(ctx)
	errs := make(chan error, 3)
	done := make(chan struct{})
	go func() {
		defer close(done)
		errs <- q.Run(ctx)
	}()
	defer func() {
		cancel()
		<-done
	}()
	for {
		if len(listeners) == 2 {
			listeners[1] = tls.NewListener(listeners[1], &tls.Config{MinVersion: tls.VersionTLS12, Certificates: []tls.Certificate{cert}})
		}
		srv := &http.Server{Handler: handler, ReadHeaderTimeout: 5 * time.Second}
		for _, l := range listeners {
			go func() {
				if err := srv.Serve(l); !errors.Is(err, http.ErrServerClosed) {
					errs <- err
				}
			}()
		}
		select {
		case <-upgrade:
			if drainQueue(ctx, srv, upgrade, 30*time.Second) {
				return upgradeAction(self), nil
			}
			listeners, err = s.listeners()
			if err != nil {
				return 0, err
			}
		case <-ctx.Done():
			srv.Close()
			return 0, nil
		case err := <-errs:
			srv.Close()
			return 0, err
		}
	}
}

func upgradeAction(self *install.Self) byte {
	if self.Handoff {
		return handoff
	}
	return legacy
}

// Stop accepting, but never tear down an active write. If the deadline
// expires, resume serving on fresh listener copies while the old requests
// finish. Only then attempt another drain with the same approved binary.
func drainQueue(ctx context.Context, srv *http.Server, upgrade chan<- struct{}, limit time.Duration) bool {
	deadline, cancel := context.WithTimeout(ctx, limit)
	defer cancel()
	if err := srv.Shutdown(deadline); err == nil {
		return true
	}
	go func() {
		if srv.Shutdown(ctx) == nil {
			upgrade <- struct{}{}
		}
	}()
	return false
}

// workerRole runs this machine's worker against the queue its install
// names, through the pinned TLS identity when one is installed. A release
// the queue names is fetched, verified and swapped in, and the worker
// re-executes itself in place (same process, same service), adopting the
// running attempts (MY-55). It returns nil once the machine has left.
func workerRole(args []string) error {
	if err := runtime.ReapInheritedChildren(); err != nil {
		return fmt.Errorf("restore inherited child waits: %w", err)
	}
	n, token, pin, err := node(args, "worker", nil)
	if err != nil {
		return err
	}
	n.Slice = runtime.WorkerSlice(n.Slice)
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if n.PersonalApp && goruntime.GOOS == "darwin" {
		// -s prevents idle system sleep on AC. Lid-close sleep still belongs
		// to macOS and goes through the ordinary sleep notice and move path.
		go func() {
			_ = exec.CommandContext(ctx, "/usr/bin/caffeinate", "-s", "-w", strconv.Itoa(os.Getpid())).Run()
		}()
	}
	hc := &http.Client{Transport: http.DefaultTransport}
	if pin != "" {
		hc.Transport = client.PinnedTransport(pin)
	}
	c, err := client.New(client.Config{Queue: n.Queue, Token: token, HTTP: hc})
	if err != nil {
		return err
	}
	exe, err := executable()
	if err != nil {
		return err
	}
	upgrade := func(ctx context.Context, t contract.ReleaseTarget) error {
		got, err := install.Upgrade(ctx, c, version, exe)
		if err == nil && got == version {
			return errors.New("the approved release is the one running")
		}
		return err
	}
	return runPlatformWorker(ctx, dev.WorkerConfig{Node: n, API: c, Transfer: files.NewTransfer(n.Queue, token, hc),
		Prober: probe.Local(n), Clock: contract.SystemClock{}, Version: version, Installed: true, Upgrade: upgrade, Restart: reexec})
}
