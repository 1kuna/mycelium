// Command myce is Mycelium v7: one binary that is the CLI, the queue role
// (myce queue), the worker role (myce join) and myce dev.
package main

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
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
	"mycelium/v7/worker"
)

// version is this binary's release, set by the build (-X main.version).
var version = "dev"

func main() {
	runtime.RunChild() // an attempt's supervisor or launcher never returns from here
	cli.Version, dev.Version = version, version
	os.Exit(run(os.Args[1:], os.Stdin, os.Stdout, os.Stderr))
}

func run(args []string, stdin io.Reader, stdout, stderr io.Writer) int {
	if len(args) > 0 {
		switch {
		case args[0] == "queue":
			return roleExit(stderr, queueRole(args[1:]))
		case args[0] == "join" && !install.Handles(args):
			return roleExit(stderr, workerRole(args[1:]))
		case args[0] == "dev":
			return dev.Session(context.Background(), args[1:], stdin, stdout, stderr)
		case install.Handles(args):
			return install.Main(args, stdout, stderr)
		}
	}
	return cli.Main(args, stdin, stdout, stderr)
}

func roleExit(stderr io.Writer, err error) int {
	if err == nil || errors.Is(err, flag.ErrHelp) {
		return 0
	}
	fmt.Fprintln(stderr, "myce:", err)
	return 1
}

// node reads the installed configuration and its token. extra adds a
// role's own flags.
func node(args []string, name string, extra func(*flag.FlagSet)) (contract.NodeConfig, string, error) {
	f := flag.NewFlagSet(name, flag.ContinueOnError)
	config := f.String("config", "", "installed config (default: the installed "+name+")")
	if extra != nil {
		extra(f)
	}
	if err := f.Parse(args); err != nil {
		return contract.NodeConfig{}, "", err
	}
	n, err := client.ReadInstalled(*config)
	if err != nil {
		return n, "", err
	}
	data, err := os.ReadFile(n.TokenFile)
	if err != nil {
		return n, "", fmt.Errorf("token file unreadable: %w", err)
	}
	return n, strings.TrimSpace(string(data)), nil
}

// queueRole serves the queue: plain HTTP on Listen for this machine, and
// the pinned TLS endpoint on JoiningListen that other machines join and
// work through, announced over mDNS (discovery grants no trust).
func queueRole(args []string) error {
	var hook string
	var allow []string
	n, token, err := node(args, "queue", func(f *flag.FlagSet) {
		f.StringVar(&hook, "health-hook", "", "executable that receives health alerts as JSON on stdin (run with --check at start)")
		f.Func("notify-allow", "host, address or CIDR a completion receiver may use besides public HTTPS (repeat)", func(v string) error {
			allow = append(allow, v)
			return nil
		})
	})
	if err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	root := filepath.Dir(n.DB)
	cfg := dev.QueueConfig{Root: root, Clock: contract.SystemClock{}, Retention: n.FileRetention, NASRoot: n.NASRoot, Hook: hook, NotifyAllow: allow,
		API: api.Options{Token: token, Release: version, Local: &contract.CompactLocal{Queue: n.Queue, Host: n.Host}}}
	q, err := dev.NewQueue(cfg)
	if err != nil {
		return err
	}
	defer q.Close()
	key, err := joiningKey(filepath.Join(root, "joining.key"))
	if err != nil {
		return err
	}
	cert, pin, err := install.Identity(key)
	if err != nil {
		return err
	}
	join, fleet := install.Handlers(q.Queue, key, token) // they need the open queue
	o := cfg.API
	o.Fingerprint, o.Join, o.Fleet = pin, join, fleet
	handler := q.HandlerWith(o)

	errs := make(chan error, 3)
	serve := func(l net.Listener) {
		srv := &http.Server{Handler: handler, ReadHeaderTimeout: 5 * time.Second}
		go func() { <-ctx.Done(); srv.Close() }()
		if err := srv.Serve(l); !errors.Is(err, http.ErrServerClosed) {
			errs <- err
		}
	}
	plain, err := net.Listen("tcp", n.Listen)
	if err != nil {
		return err
	}
	go serve(plain)
	if n.JoiningListen != "" {
		l, err := net.Listen("tcp", n.JoiningListen)
		if err != nil {
			return err
		}
		go serve(tls.NewListener(l, &tls.Config{MinVersion: tls.VersionTLS12, Certificates: []tls.Certificate{cert}}))
		if unadvertise, err := install.Advertise(l.Addr().(*net.TCPAddr).Port, pin); err == nil {
			defer unadvertise()
		} else {
			fmt.Fprintln(os.Stderr, "myce queue: mDNS announcement unavailable:", err)
		}
	}
	go func() { errs <- q.Run(ctx) }()
	select {
	case <-ctx.Done():
		return nil
	case err := <-errs:
		return err
	}
}

// joiningKey is the queue's Ed25519 joining identity, made once.
func joiningKey(path string) ([]byte, error) {
	if key, err := os.ReadFile(path); err == nil {
		return key, nil
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	_, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		return nil, err
	}
	seed := key.Seed()
	if err := os.WriteFile(path, seed, 0o600); err != nil {
		return nil, err
	}
	return seed, nil
}

// workerRole runs this machine's worker against the queue its install
// names, through the pinned TLS identity when one is installed. A release
// the queue names is fetched, verified and swapped in; the service manager
// restarts the worker, which adopts the running attempts (MY-55).
func workerRole(args []string) error {
	n, token, err := node(args, "worker", nil)
	if err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	hc := &http.Client{Transport: http.DefaultTransport}
	if n.Fingerprint != "" {
		hc.Transport = client.PinnedTransport(n.Fingerprint)
	}
	c, err := client.New(client.Config{Queue: n.Queue, Token: token, HTTP: hc})
	if err != nil {
		return err
	}
	exe, err := os.Executable()
	if err == nil {
		exe, err = filepath.EvalSymlinks(exe)
	}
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
	err = dev.RunWorker(ctx, dev.WorkerConfig{Node: n, API: c, Transfer: files.NewTransfer(n.Queue, token, hc),
		Prober: probe.Local(n), Clock: contract.SystemClock{}, Version: version, Upgrade: upgrade})
	if errors.Is(err, worker.ErrUpgraded) {
		return nil // exit cleanly; the service starts the new binary
	}
	return err
}
