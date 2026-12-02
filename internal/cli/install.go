package cli

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"mycelium/internal/myce"
	"mycelium/internal/skillbundle"
)

func setupCommand(args []string) error {
	home, e := os.UserHomeDir()
	if e != nil {
		return e
	}
	if err := RunSetupWithInstaller(args, myce.LocalMachineProbe(), home, myce.LookupWorkerAccount, myce.Install); err != nil {
		return err
	}
	if args[0] == "install" && !myce.HasSetupFlag(args[1:], "--dry-run") {
		// An installed CLI carries this release's agent skill into each agent
		// home on the machine; skill trouble never fails the installation.
		if dirs := skillbundle.Dirs(home, os.Getenv("CODEX_HOME")); len(dirs) > 0 {
			if err := skillbundle.New(myce.BuildVersion, os.Stdout).Install(dirs, false, false); err != nil {
				fmt.Fprintln(os.Stderr, err)
			}
		}
	}
	return nil
}

const installUsage = "usage: myce install worker|queue [--dry-run] [options]"

// RunSetupWithInstaller parses install and uninstall. Install measures the
// machine; each option is a fact it can't measure.
func RunSetupWithInstaller(args []string, probe myce.MachineProbe, home string, lookup func(string) (myce.WorkerAccount, error), install myce.SetupInstaller) error {
	if len(args) == 0 || args[0] != "install" && args[0] != "uninstall" {
		return errors.New("usage: myce install|uninstall")
	}
	options := myce.SetupOptions{Action: args[0], Role: "worker", Explicit: map[string]bool{}}
	flags := args[1:]
	if options.Action == "install" {
		if len(flags) == 1 && (flags[0] == "--help" || flags[0] == "-h") {
			fmt.Fprintln(os.Stderr, installUsage+"\nRun myce install worker --help or myce install queue --help for options.")
			return flag.ErrHelp
		}
		if len(flags) == 0 || flags[0] != "worker" && flags[0] != "queue" {
			return errors.New(installUsage)
		}
		options.Role, flags = flags[0], flags[1:]
	}
	name := options.Action
	if name == "install" {
		name += " " + options.Role
	}
	f := flag.NewFlagSet(name, flag.ContinueOnError)
	v := &options.Values
	f.StringVar(&options.Config, "config", "", "existing installation's config, when it isn't in the default place")
	f.BoolVar(&options.DryRun, "dry-run", false, "check and print the plan without changing anything")
	modelConfig := false
	var enrollment myce.EnrollmentOptions
	if options.Action == "uninstall" {
		f.BoolVar(&options.UninstallNow, "now", false, "stop and restart non-resumable jobs elsewhere instead of waiting for them")
	} else {
		f.StringVar(&v.Queue, "queue", "", "queue address, when it moved or can't be discovered")
		f.StringVar(&v.NAS, "nas", "", "the fleet NAS mount, when more than one share is mounted or it isn't found")
		f.Func("model-config", "removed (MY-69)", func(string) error { modelConfig = true; return nil })
		f.StringVar(&v.EnvironmentCatalog, "environment-config", "", "environment catalog the queue and workers share")
		if options.Role == "queue" {
			f.StringVar(&v.Listen, "listen", "", "address the queue serves on (default 127.0.0.1:7331); which network sees it is your choice")
			f.StringVar(&v.SharedAuthority, "shared-authority", "", "shared-queue PostgreSQL authority DSN, without a password")
			f.StringVar(&v.SharedAuthorityPasswordFile, "shared-authority-password-file", "", "private file (chmod 600) holding that authority's password")
			f.StringVar(&v.FileStore, "file-store", "", "file store every shared-queue member serves, as chosen at cutover (empty: beside the database)")
			f.StringVar(&v.Checkpoints, "checkpoints", "", "checkpoint root the cutover used, when it isn't NAS/mycelium/checkpoints")
			f.StringVar(&v.DB, "db", "", "database a rollback restored into")
			f.Int64Var(&v.FileStoreBytes, "file-store-bytes", 0, "disk bytes given to job files (default 100 GiB)")
			f.Int64Var(&v.FileStoreProductionReserve, "file-store-production-reserve", 0, "file store bytes kept for production work")
		} else {
			f.StringVar(&options.Instance, "instance", "", "Linux worker instance name, for one worker per card")
			f.StringVar(&v.Device, "device", "", "card this instance owns")
			f.Float64Var(&v.ReserveHostMemoryGB, "reserve-host-memory-gb", 0, "host RAM the owner keeps for itself")
			f.Float64Var(&v.Detection.MemoryGB, "memory-gb", 0, "memory of a card that can't report it")
			f.Var((*myce.NativeRootPaths)(&v.NativeReadRoots), "native-read-root", "folder native jobs may read (repeat; empty clears)")
			f.Var((*myce.NativeRootPaths)(&v.NativeExecuteRoots), "native-exec-root", "folder native jobs may read and execute (repeat; empty clears)")
			f.StringVar(&options.InstalledReleaseManifest, "installed-release-manifest", "", "signed manifest of the installed release, when recovery asks for it")
			// The pasted join line supplies these; nobody types them.
			f.Bool("enroll", false, "")
			f.StringVar(&enrollment.Pin, "pin", "", "")
			f.BoolVar(&enrollment.TicketStdin, "ticket-stdin", false, "")
			f.StringVar(&enrollment.Version, "release-version", myce.BuildVersion, "")
			f.StringVar(&enrollment.SHA, "release-sha", "", "")
			hideFlags(f, "enroll", "pin", "ticket-stdin", "release-version", "release-sha")
		}
	}
	if myce.HasSetupFlag(flags, "--ticket") {
		return errors.New("enrollment ticket requires --ticket-stdin; argv tickets are refused")
	}
	if err := f.Parse(flags); err != nil {
		return err
	}
	if modelConfig {
		return myce.RemovedModelEndpoint() // Typed, not flattened by the flag package.
	}
	if f.NArg() != 0 {
		return errors.New("unexpected setup arguments")
	}
	f.Visit(func(v *flag.Flag) { options.Explicit[v.Name] = true })
	signals, stopSignals := signal.NotifyContext(context.Background(), syscall.SIGHUP, os.Interrupt, syscall.SIGTERM)
	defer stopSignals()
	if options.Action == "uninstall" {
		return myce.RunUninstall(signals, options, myce.BoundSetupProbe(probe), home, os.Stdout)
	}
	probe = myce.BoundSetupProbe(probe)
	if options.Explicit["enroll"] {
		enrollment.Timeout = 2 * time.Minute
		return myce.RunEnrollment(signals, enrollment, options, probe, home, lookup, os.Stdin, os.Stdout, os.Stderr)
	}
	return myce.RunSetup(signals, options, probe, home, lookup, myce.SetupWithServiceSession(install), context.WithCancel, os.Stdout, os.Stderr)
}

func serviceCommand(args []string) error {
	f := flag.NewFlagSet("service", flag.ContinueOnError)
	path := f.String("config", "", "private installed configuration")
	custodian := f.String("attempt-custodian", "", "internal detached attempt owner")
	if e := f.Parse(args); e != nil {
		return e
	}
	if *path == "" {
		return errors.New("service requires --config")
	}
	for _, arg := range f.Args() {
		if arg == "--local-disable-receipts" || strings.HasPrefix(arg, "--local-disable-receipts=") {
			return myce.ErrLegacyLocalDisableReceipts
		}
	}
	return myce.RunInstalledService(*path, *custodian, f.Args(), Run)
}
