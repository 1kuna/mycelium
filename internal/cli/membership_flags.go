package cli

import (
	"flag"
	"fmt"
	"io"
	"slices"
	"strings"

	"mycelium/internal/myce"
)

// Old Linux units supply these settings in their join argv. New units load
// them from the same saved config used by the installer.
// retiredFlags belong to features removed under MY-69. Installed units can
// still pass them; the runtime commands accept and ignore them.
var retiredFlags = strings.Join(append([]string{"model-copy-parallel", "model-idle", "model-wait", "models"}, myce.RetiredServiceFlags...), " ")

var legacyJoinFlags = []string{
	"daily-use", "laptop", "desktop", "cpu-budget-cores", "reserve-cpu-cores",
	"host-memory-budget-gb", "host-memory-budget-measured", "reserve-host-memory-gb",
	"memory-gb", "memory-ceiling-slack-gb", "memory-mode", "require-memory-ceilings", "reserve-memory-gb",
	"onboarding-benchmark",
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

func runtimeFlags(source *flag.FlagSet) *flag.FlagSet {
	var visible, hidden string
	switch source.Name() {
	case "join":
		visible = "checkpoint-root device environments environment-cache environment-cache-bytes environment-config " +
			"environment-root extension-root fake-memory-gb file-cache file-cache-bytes gpu gpu-telemetry-helper heartbeat " +
			"host-id job-file-root joining-file log-retention max-jobs model-cache model-cache-bytes " +
			"model-root name " +
			"native-read-root native-exec-root queue secret-root state-dir token"
		hidden = "attempt-custodian device-settings enrollment memory-swap-max-bytes service-config shared-queue-proof " +
			strings.Join(legacyJoinFlags, " ") + " " + retiredFlags
	case "queue":
		visible = "allow-downgrade checkpoints db debug-listen deadline-loss-timeout discovery discovery-listen " +
			"environment-config experiment-loss-timeout file-retention file-store file-store-bytes file-store-production-reserve " +
			"health-notify notify-allow health-storage-delay checkpoint-expiry-grace host-config identity-dir listen log-retention " +
			"production-infrastructure-retries " +
			"production-loss-timeout project-config queue release-ca release-key release-manifest release-url restart-grace " +
			"shared-authority shared-authority-password-file token"
		hidden = "service-config shared-queue-proof queue-commit-under-lock completion-webhooks upload-spool-bytes upload-spool-dir " + retiredFlags
	case "dev":
		visible = "checkpoints db environment-cache-bytes environment-config environments extension-root fake-memory-gb " +
			"fake-unified-memory file-retention file-store file-store-bytes file-store-production-reserve gpu heartbeat host-config " +
			"host-id job-file-root listen " +
			"production-infrastructure-retries project-config token workers"

	}
	visibleNames, hiddenNames := strings.Fields(visible), strings.Fields(hidden)
	flags := filteredFlags(source, func(name string) bool {
		return slices.Contains(visibleNames, name) || slices.Contains(hiddenNames, name)
	})
	hideFlags(flags, hiddenNames...)
	return flags
}

func hideFlags(flags *flag.FlagSet, hidden ...string) {
	help := filteredFlags(flags, func(name string) bool { return !slices.Contains(hidden, name) })
	flags.Usage = func() {
		fmt.Fprintf(flags.Output(), "Usage of myce %s [flags]:\n", flags.Name())
		help.PrintDefaults()
	}
}

const legacyWorkerSettingsNotice = myce.LegacyWorkerSettingsNotice

func loadJoinSettings(f *flag.FlagSet, config, name string, notice io.Writer) (*myce.ServiceConfig, error) {
	explicit := make(map[string]bool)
	f.Visit(func(v *flag.Flag) { explicit[v.Name] = true })
	legacy := false
	for _, option := range legacyJoinFlags {
		if explicit[option] {
			if config == "" {
				if option == "reserve-memory-gb" {
					return nil, fmt.Errorf("flag provided but not defined: -%s; %s", option, myce.ErrUnifiedMemoryReserve)
				}
				return nil, fmt.Errorf("flag provided but not defined: -%s", option)
			}
			legacy = true
		}
	}
	if config == "" {
		return nil, nil
	}
	c, err := myce.ReadServiceConfig(config)
	if err != nil {
		return nil, err
	}
	if c.Role != "worker" || c.Name != name {
		return nil, fmt.Errorf("installed worker identity mismatch")
	}
	// Explicit values in older service files still take precedence.
	saved := c.ServiceFlagValues()
	for _, name := range legacyJoinFlags {
		if value := saved[name]; !explicit[name] && value != "" {
			if err := f.Set(name, value); err != nil {
				return nil, err
			}
		}
	}
	if legacy || c.LegacyWorkerOptions {
		fmt.Fprintln(notice, legacyWorkerSettingsNotice)
	}
	return &c, nil
}
