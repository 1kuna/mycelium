package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"slices"
	"strings"
	"syscall"

	"mycelium/internal/myce"
)

func setupCommand(args []string) error {
	home, e := os.UserHomeDir()
	if e != nil {
		return e
	}
	if err := setupCommandWithProbe(args, myce.LocalMachineProbe(), home); err != nil {
		return err
	}
	if len(args) > 0 && (args[0] == "install" || args[0] == "host") && !hasEnrollmentFlag(args[1:], "--dry-run") {
		// An installed CLI carries this release's agent skill into each agent
		// home on the machine; skill trouble never fails the installation.
		if dirs := defaultSkillDirs(home, os.Getenv("CODEX_HOME")); len(dirs) > 0 {
			if err := localSkillInstaller(os.Stdout).install(dirs, false, false); err != nil {
				fmt.Fprintln(os.Stderr, err)
			}
		}
	}
	return nil
}
func setupCommandWithProbe(args []string, probe myce.MachineProbe, home string) error {
	return setupCommandWithAccountLookup(args, probe, home, myce.LookupWorkerAccount)
}
func setupCommandWithAccountLookup(args []string, probe myce.MachineProbe, home string, lookup func(string) (myce.WorkerAccount, error)) error {
	return setupCommandWithInstaller(args, probe, home, lookup, myce.Install)
}

// Storage validation has per-operation progress bounds. Keep cancellation across
// the install; service waits follow systemd and ordinary probes stay bounded.
func boundedSetupProbe(probe myce.MachineProbe) myce.MachineProbe {
	command, commandEnv := probe.Command, probe.CommandEnv
	if command != nil {
		probe.Command = myce.BoundSetupCommand(command)
	}
	if commandEnv != nil {
		probe.CommandEnv = func(ctx context.Context, env map[string]string, name string, args ...string) ([]byte, error) {
			return myce.BoundSetupCommand(func(ctx context.Context, name string, args ...string) ([]byte, error) {
				return commandEnv(ctx, env, name, args...)
			})(ctx, name, args...)
		}
	}
	return probe
}

func setupCommandWithInstaller(args []string, probe myce.MachineProbe, home string, lookup func(string) (myce.WorkerAccount, error), install func(context.Context, myce.ServiceConfig, string, string, func(context.Context, string, ...string) ([]byte, error)) error) error {
	setupContext := myce.SetupTimeout
	if len(args) > 0 && (args[0] == "install" || args[0] == "uninstall") {
		setupContext = context.WithCancel
		probe = boundedSetupProbe(probe)
	}
	return setupCommandWithInstallerTimeout(args, probe, home, lookup, func(ctx context.Context, c myce.ServiceConfig, executable, token string, command func(context.Context, string, ...string) ([]byte, error)) error {
		if err := ensureSetupServiceSession(ctx, c, command); err != nil {
			return err
		}
		return install(ctx, c, executable, token, command)
	}, setupContext)
}

func ensureSetupServiceSession(ctx context.Context, c myce.ServiceConfig, command func(context.Context, string, ...string) ([]byte, error)) error {
	if c.Role != "worker" || c.AllowDeviceless {
		return nil
	}
	_, err := myce.EnsureOnboardingServiceSession(ctx, c, command)
	return err
}

func setupCommandWithInstallerTimeout(args []string, probe myce.MachineProbe, home string, lookup func(string) (myce.WorkerAccount, error), install func(context.Context, myce.ServiceConfig, string, string, func(context.Context, string, ...string) ([]byte, error)) error, setupTimeout func(context.Context) (context.Context, context.CancelFunc)) error {
	if len(args) >= 2 && args[0] == "install" && args[1] == "worker" && hasEnrollmentFlag(args[2:], "--enroll") {
		return enrollmentCommand(args, probe, home, lookup)
	}
	operator := len(args) >= 2 && args[0] == "host" && args[1] == "install"
	if operator {
		if len(args) < 3 || args[2] != "worker" {
			return errors.New("usage: myce host install worker [flags]")
		}
		args = args[1:]
	}
	var e error
	if len(args) == 0 || (args[0] != "install" && args[0] != "uninstall" && args[0] != "doctor") {
		return errors.New("usage: myce install|uninstall|doctor")
	}
	action := args[0]
	role := "worker"
	flags := args[1:]
	if action == "install" {
		if len(flags) == 1 && (flags[0] == "--help" || flags[0] == "-h") {
			fmt.Fprintln(os.Stderr, "Usage: myce install worker|queue [flags]\nRun myce install worker --help or myce install queue --help for options.")
			return flag.ErrHelp
		}
		if len(flags) == 0 {
			return errors.New("usage: myce install worker|queue [flags]")
		}
		role = flags[0]
		if role != "worker" && role != "queue" {
			return errors.New("usage: myce install worker|queue [flags]")
		}
		flags = flags[1:]
	}
	command := action
	if action == "install" {
		command += " " + role
		if operator {
			command = "host " + command
		}
	}
	f := flag.NewFlagSet(command, flag.ContinueOnError)
	if action == "doctor" {
		f.Usage = func() {
			fmt.Fprintln(f.Output(), "Usage of doctor:")
			fmt.Fprintln(f.Output(), "Consumer diagnosis (read-only): myce doctor --project [--adapter FILE] [--entry NAME] [--notify EXECUTABLE] [--json]")
			fmt.Fprintln(f.Output(), "Installation diagnosis: myce doctor [options] (installed config)")
			f.PrintDefaults()
		}
	}
	root := f.String("root", "", "installation root")
	var instance, installedReleaseManifest string
	var dry, redetect, uninstallNow bool
	if action != "doctor" {
		f.BoolVar(&dry, "dry-run", false, "print the plan without applying it")
	}
	if action == "uninstall" {
		f.BoolVar(&uninstallNow, "now", false, "stop and restart non-resumable jobs elsewhere instead of waiting for them")
	}
	if action == "install" {
		if role == "worker" {
			f.StringVar(&instance, "instance", "", "Linux worker instance")
			f.StringVar(&installedReleaseManifest, "installed-release-manifest", "", "signed manifest for the installed release when its executable mapping is private")
			f.BoolVar(&redetect, "redetect", false, "re-detect hardware without changing saved selectors or per-device budgets")
		}
		f.Bool("force", false, "deprecated compatibility option; explicit flags authorize changes")
		f.BoolFunc("local-disable-receipts", "retired; reinstall without this option", func(string) error { return myce.ErrLegacyLocalDisableReceipts })
	}
	// Parsed values are separate from the effective config. These defaults are
	// used only for a fresh plan, after saved-config discovery has failed.
	values := myce.DefaultInstallConfig(home, probe.OS, env("MYCE_QUEUE", "http://127.0.0.1:7331"))
	defaults := values
	if action == "install" {
		myce.RegisterInstallFlags(f, &values)
		f = installFlags(f, role, operator)
	} else {
		f.StringVar(&values.Config, "config", "", "installed config path")
	}
	if e = f.Parse(flags); e != nil {
		return e
	}
	if f.NArg() != 0 {
		return errors.New("unexpected setup arguments")
	}
	signals, stopSignals := signal.NotifyContext(context.Background(), syscall.SIGHUP, os.Interrupt, syscall.SIGTERM)
	defer stopSignals()
	explicit := map[string]bool{}
	f.Visit(func(v *flag.Flag) { explicit[v.Name] = true })
	return myce.RunSetup(signals, myce.SetupOptions{
		Action: action, Role: role, Root: *root, Instance: instance, InstalledReleaseManifest: installedReleaseManifest,
		Operator: operator, DryRun: dry, Redetect: redetect, UninstallNow: uninstallNow,
		Values: values, Defaults: defaults, Explicit: explicit,
	}, probe, home, lookup, install, setupTimeout, os.Stdout, os.Stderr)
}

func installFlags(source *flag.FlagSet, role string, operator bool) *flag.FlagSet {
	common := "config dry-run environment-config environment-file io-weight log-retention model-config name nas queue require-mounted-nas root state-dir "
	visible := common
	hidden := "force local-disable-receipts"
	if role == "worker" {
		visible += "allow-deviceless checkpoint-root device environment-cache environment-cache-bytes environment-root fake-memory-gb " +
			"file-cache-bytes gpu gpu-telemetry-helper heartbeat host-id installed-release-manifest instance joining-file " +
			"model-advertise model-cache model-cache-bytes model-listen model-root native-read-root native-exec-root redetect secret-root"
		hidden += " enrollment memory-swap-max-bytes"
		if operator {
			visible += " reserve-memory-gb reserve-host-memory-gb"
		} else {
			hidden += " reserve-memory-gb"
		}
	} else {
		visible += "checkpoints cpu-quota db deadline-loss-timeout discovery-listen experiment-loss-timeout file-retention file-store " +
			"file-store-bytes file-store-production-reserve host-config listen memory-max nice no-new-privileges output-delivery-root " +
			"private-devices production-infrastructure-retries production-loss-timeout project-config restart-grace " +
			"save-settings-only shared-authority shared-authority-password-file tasks-max upload-spool-bytes upload-spool-dir"
	}
	visibleNames, hiddenNames := strings.Fields(visible), strings.Fields(hidden)
	flags := filteredFlags(source, func(name string) bool {
		return slices.Contains(visibleNames, name) || slices.Contains(hiddenNames, name)
	})
	hideFlags(flags, hiddenNames...)
	return flags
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
	return myce.RunInstalledService(*path, *custodian, f.Args(), run)
}
