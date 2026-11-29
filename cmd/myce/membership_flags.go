package main

import (
	"flag"
	"fmt"
	"slices"
)

var detectedMachineFlags = []string{
	"daily-use", "laptop", "desktop",
	"cpu-budget-cores", "reserve-cpu-cores",
	"host-memory-budget-gb", "host-memory-budget-measured", "reserve-host-memory-gb",
	"memory-gb", "memory-ceiling-slack-gb", "memory-mode", "require-memory-ceilings", "reserve-memory-gb",
}

func filteredFlags(source *flag.FlagSet, include func(string) bool) *flag.FlagSet {
	flags := flag.NewFlagSet(source.Name(), flag.ContinueOnError)
	flags.SetOutput(source.Output())
	source.VisitAll(func(option *flag.Flag) {
		if include(option.Name) {
			flags.Var(option.Value, option.Name, option.Usage)
			flags.Lookup(option.Name).DefValue = option.DefValue
		}
	})
	return flags
}

func membershipFlags(source *flag.FlagSet) *flag.FlagSet {
	switch source.Name() {
	case "leave":
		return filteredFlags(source, func(name string) bool {
			return slices.Contains([]string{"config", "joining-file", "name", "now", "queue", "token"}, name)
		})
	case "join":
		flags := filteredFlags(source, func(name string) bool {
			return slices.Contains(detectedMachineFlags, name) || slices.Contains([]string{
				"attempt-custodian", "checkpoint-root", "curve-max-concurrency", "device", "device-settings",
				"enrollment", "environments", "environment-cache", "environment-cache-bytes", "environment-config",
				"environment-root", "extension-root", "file-cache", "file-cache-bytes", "gpu",
				"gpu-telemetry-helper", "heartbeat", "host-id", "job-file-root", "joining-file", "log-retention",
				"max-jobs", "memory-swap-max-bytes", "model-advertise", "model-cache", "model-cache-bytes",
				"model-config", "model-copy-parallel", "model-idle", "model-listen", "model-root",
				"model-wait", "models", "model-approval-root", "name", "native-read-root", "native-exec-root",
				"onboarding-benchmark", "preemption-stop-grace", "production-stop-grace", "queue", "secret-root",
				"service-config", "shared-queue-proof", "state-dir", "token",
			}, name)
		})
		hideFlags(flags, "attempt-custodian", "curve-max-concurrency", "device-settings", "enrollment",
			"memory-swap-max-bytes", "onboarding-benchmark", "model-approval-root", "production-stop-grace",
			"service-config", "shared-queue-proof")
		return flags
	default:
		return source
	}
}

func hideFlags(flags *flag.FlagSet, internal ...string) {
	help := filteredFlags(flags, func(name string) bool {
		return !slices.Contains(detectedMachineFlags, name) && !slices.Contains(internal, name)
	})
	flags.Usage = func() {
		fmt.Fprintf(flags.Output(), "Usage of myce %s [flags]:\n", flags.Name())
		help.PrintDefaults()
	}
}

func detectedMachineFlagError(name string) error {
	return fmt.Errorf("--%s is retired: Mycelium detects battery and chassis and measures available CPU and memory automatically", name)
}

func checkDetectedMachineFlags(flags *flag.FlagSet, synthetic bool) error {
	var retired string
	flags.Visit(func(v *flag.Flag) {
		if retired != "" || !slices.Contains(detectedMachineFlags, v.Name) {
			return
		}
		switch v.Name {
		case "cpu-budget-cores", "host-memory-budget-gb", "reserve-host-memory-gb", "reserve-memory-gb":
			// Hidden operator slice and owner reserve.
			return
		case "memory-gb", "memory-mode":
			if synthetic {
				return
			}
		}
		retired = v.Name
	})
	if retired == "" {
		return nil
	}
	return detectedMachineFlagError(retired)
}
