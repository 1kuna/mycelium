package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"os/user"
	"path/filepath"
	"syscall"
	"time"

	"mycelium/internal/myce"
)

func extensionCommand(args []string) error {
	if len(args) == 0 {
		return errors.New("usage: myce extension init|add|list|check [flags] [folder|name@version]")
	}
	if args[0] == "init" {
		return extensionInit(args[1:])
	}
	f := flag.NewFlagSet("extension "+args[0], flag.ContinueOnError)
	root := f.String("root", myce.DefaultExtensionRoot(), "local extension library and download cache (default: installed worker root, then user cache)")
	environmentRoot := f.String("environment-cache", "", "existing local environment cache for variant checks (default: installed worker cache)")
	environmentLimit := f.Int64("environment-cache-bytes", 0, "environment cache bytes (omitted: auto-size from cache disk)")
	queue := f.String("queue", env("MYCE_QUEUE", ""), "queue address")
	token := f.String("token", env("MYCE_TOKEN", ""), "queue token (prefer MYCE_TOKEN)")
	// DefValue is only help text; keep the actual environment default private.
	f.Lookup("token").DefValue = ""
	config := f.String("config", "", "installed config (default: installed worker, then queue)")
	joining := f.String("joining-file", env("MYCE_JOINING_FILE", ""), "privately supplied invitation (discovery plus saved address)")
	reserve := f.Bool("reserve", false, "reserve the target device (CPU check: host) until each check is terminal and physically released")
	reserveOwner := f.String("owner", "", "reservation owner attribution (default: OS username)")
	reserveReason := f.String("reason", "extension qualification", "reservation reason")
	reserveLifetime := f.Duration("max-lifetime", myce.DefaultReservationLifetime, "reservation lost-binding backstop, at most 24h; live jobs and pending cleanup retain the fence")
	static := f.Bool("static", false, "validate folder without executing or qualifying")
	host := f.String("host", "", "this host's configured worker host ID (default: installed worker; local execution only)")
	digest := f.String("digest", "", "require exact extension SHA-256")
	local := f.Bool("local", false, "add locally without registering with the queue")
	platform := f.String("gpu", "", "qualification platform: cpu, cuda, xpu, metal or fake")
	device := f.String("device", "", "same selector as join --device")
	timeout := f.Duration("timeout", 10*time.Minute, "check execution time limit per command (excludes waiting to start)")
	if err := f.Parse(args[1:]); err != nil {
		return err
	}
	var worker myce.ServiceConfig
	var installedWorker bool
	if args[0] == "check" && !*static {
		worker, installedWorker = installedExtensionWorker(*config)
		if *host != "" && (!installedWorker || *host != worker.HostID) {
			return fmt.Errorf("runtime checks execute on the target host %q: run myce extension check there as the installation owner, or submit the useful job so the queue runs native qualification", *host)
		}
	}
	if *reserve && (args[0] != "check" || *static || *reserveLifetime <= 0 || *reserveLifetime > myce.MaxReservationLifetime) {
		return errors.New("--reserve requires a runtime check and --max-lifetime in (0, 24h]")
	}
	if *reserve && *reserveOwner == "" {
		u, err := user.Current()
		if err != nil {
			return err
		}
		*reserveOwner = u.Username
	}
	explicitRoot := false
	f.Visit(func(flag *flag.Flag) {
		if flag.Name == "root" {
			explicitRoot = true
		}
	})
	if !explicitRoot {
		if installed := installedExtensionRoot(*config); installed != "" {
			*root = installed
		}
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	// Local operations remain usable without installed authority. Resolve the
	// shared pinned client only for operations that contact the queue.
	var client myce.Client
	if args[0] == "add" && !*local || args[0] == "check" && !*static {
		var err error
		client, err = runClient(*config, *joining, *queue, *token)
		if err != nil {
			return err
		}
	}
	switch args[0] {
	case "add":
		if f.NArg() != 1 {
			return errors.New("extension add requires a small folder")
		}
		var publisher *myce.Client
		if !*local {
			publisher = &client
		}
		e, warnings, err := myce.AddLocalExtension(ctx, *root, f.Arg(0), publisher)
		for _, warning := range warnings {
			fmt.Fprintln(os.Stderr, "portability advisory: "+warning)
		}
		if err != nil {
			return err
		}
		fmt.Printf("added %s@%s %s\n", e.Name, e.Version, e.Digest)
		return nil
	case "list":
		if f.NArg() != 0 {
			return errors.New("extension list accepts no positional arguments")
		}
		extensions, err := myce.LocalExtensions(*root)
		if err != nil {
			return err
		}
		if *platform == "" {
			for i := range extensions {
				extensions[i].Files = nil
			}
			return json.NewEncoder(os.Stdout).Encode(extensions)
		}
		probe, cancel := context.WithTimeout(ctx, 15*time.Second)
		fingerprint, _ := myce.ExtensionFingerprint(probe, *platform, *device)
		cancel()
		for _, r := range myce.LocalExtensionReports(*root, *platform, fingerprint) {
			fmt.Println(myce.FormatExtensionReport(r))
		}
		return nil
	case "check":
		if *static {
			if f.NArg() != 1 {
				return errors.New("check --static requires a folder")
			}
			e, err := myce.CheckExtensionFolder(f.Arg(0), *digest)
			if err != nil {
				return fmt.Errorf("FAIL static: %w", err)
			}
			fmt.Printf("PASS static %s@%s %s (not qualified)\n", e.Name, e.Version, e.Digest)
			return nil
		}
		if installedWorker {
			if *host == "" {
				*host = worker.HostID
			}
			if *environmentRoot == "" {
				*environmentRoot = worker.EnvironmentCache
			}
			if *platform == "" || *platform != "cpu" && *device == "" {
				return errors.New("runtime check requires --gpu and (for GPUs) --device on an installed worker")
			}
		}
		if explicitRoot {
			warnExtensionCheckRoot(os.Stderr, *config, *root)
		}
		target, err := myce.ResolveExtensionCheckTarget(ctx, client, *host, *platform, *device, *environmentRoot)
		if err != nil {
			return err
		}
		if f.NArg() != 1 || target.Platform == "" || *timeout <= 0 {
			return errors.New("check requires --gpu, positive --timeout and name@version")
		}
		var reservation *myce.ReservationOptions
		if *reserve {
			reservation = &myce.ReservationOptions{Owner: *reserveOwner, Reason: *reserveReason, MaxLifetime: reserveLifetime.String()}
		}
		reports, err := myce.CheckInstalledExtension(ctx, client, myce.InstalledExtensionCheck{
			Root: *root, Selector: f.Arg(0), Digest: *digest, Target: target,
			EnvironmentLimit: *environmentLimit, Timeout: *timeout, Reservation: reservation,
		}, os.Stderr)
		for _, r := range reports {
			fmt.Println(myce.FormatExtensionReport(r))
			if r.CheckID != "" {
				fmt.Printf("check ID %s (queue submission key)\n", r.CheckID)
			}
		}
		if err != nil {
			return err
		}
		fmt.Printf("PASS check %s\n", f.Arg(0))
		return nil
	default:
		return errors.New("unknown extension command")
	}
}

// Qualification reports belong to the root checked; they are not transferred
// to an installed worker. Inspect local configuration even with explicit queue
// credentials, which bypass installed authority resolution.
func warnExtensionCheckRoot(out io.Writer, config, root string) {
	workerRoot := installedExtensionRoot(config)
	if workerRoot == "" {
		return
	}
	checkRoot, err := filepath.Abs(root)
	if err != nil || checkRoot == workerRoot {
		return
	}
	// Relative paths and symlink aliases to the same directory are safe.
	checkInfo, checkErr := os.Stat(checkRoot)
	workerInfo, workerErr := os.Stat(workerRoot)
	if checkErr == nil && workerErr == nil && os.SameFile(checkInfo, workerInfo) {
		return
	}
	fmt.Fprintf(out, "WARNING: checking extension root %q; installed worker extension root is %q. The live worker is not qualified by this check. Rerun with --root %q to qualify the worker.\n", checkRoot, workerRoot, workerRoot)
}

// Read only local worker settings, without requiring queue credentials for
// offline extension commands. Installed workers use their spool's extensions.
func installedExtensionRoot(config string) string {
	c, ok := installedExtensionWorker(config)
	if !ok || c.State == "" {
		return ""
	}
	root, _ := filepath.Abs(filepath.Join(c.State, "extensions"))
	return root
}

func installedExtensionWorker(config string) (myce.ServiceConfig, bool) {
	if config == "" {
		home, _ := os.UserHomeDir()
		config = filepath.Join(home, ".local", "share", "mycelium", "worker", "config.json")
	}
	c, err := myce.ReadServiceConfig(config)
	return c, err == nil && c.Role == "worker"
}
