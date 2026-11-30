package main

import (
	"errors"
	"flag"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"

	"mycelium/internal/myce"
)

func TestCommandFlagSets(t *testing.T) {
	const client = "config joining-file queue token "
	for _, tc := range []struct {
		command string
		flags   string
	}{
		{"join", "checkpoint-root device environment-cache environment-cache-bytes environment-config environment-root environments extension-root fake-memory-gb file-cache file-cache-bytes gpu gpu-telemetry-helper heartbeat host-id job-file-root joining-file log-retention max-jobs model-advertise model-cache model-cache-bytes model-config model-copy-parallel model-idle model-listen model-root model-wait models name native-exec-root native-read-root queue secret-root state-dir token"},
		{"queue", "allow-downgrade checkpoint-expiry-grace checkpoints db debug-listen deadline-loss-timeout discovery discovery-listen environment-config experiment-loss-timeout file-retention file-store file-store-bytes file-store-production-reserve health-notify health-storage-delay host-config identity-dir listen log-retention model-config model-idle model-wait output-delivery-root production-infrastructure-retries production-loss-timeout project-config queue release-ca release-key release-manifest release-url restart-grace shared-authority shared-authority-password-file token upload-spool-bytes upload-spool-dir"},
		{"dev", "checkpoints db environment-cache-bytes environment-config environments extension-root fake-gpus fake-memory-gb fake-unified-memory file-retention file-store file-store-bytes file-store-production-reserve gpu heartbeat host-config host-id job-file-root listen model-config model-idle model-wait models output-delivery-root production-infrastructure-retries project-config token workers"},
		{"leave", client + "name now"},
		{"submit", client + "files-from"},
		{"usage", client + "by since"},
		{"efficiency", client + "json project"},
		{"cancel", client + "key project timeout wait"},
		{"status", client + "before full history idle-intervals idle-since jobs json limit section-detail sections"},
		{"ledger", client + "after high-water limit"},
		{"logs", client + "after follow"},
		{"install worker", "allow-deviceless checkpoint-root config device dry-run environment-cache environment-cache-bytes environment-config environment-file environment-root fake-memory-gb file-cache-bytes gpu gpu-telemetry-helper heartbeat host-id installed-release-manifest instance io-weight joining-file log-retention model-advertise model-cache model-cache-bytes model-config model-listen model-root name nas native-exec-root native-read-root queue redetect require-mounted-nas root secret-root state-dir"},
		{"install queue", "checkpoints config cpu-quota db deadline-loss-timeout discovery-listen dry-run environment-config environment-file experiment-loss-timeout file-retention file-store file-store-bytes file-store-production-reserve host-config io-weight listen log-retention memory-max model-config name nas nice no-new-privileges output-delivery-root private-devices production-infrastructure-retries production-loss-timeout project-config queue require-mounted-nas restart-grace root save-settings-only shared-authority shared-authority-password-file state-dir tasks-max upload-spool-bytes upload-spool-dir"},
		{"uninstall", "config dry-run now root"},
		{"host drain", client + "expected-return reason timeout wait"},
		{"host disable", client + "expected-return reason stop timeout wait"},
		{"host resume", client},
		{"host status", client + "timeout wait"},
		{"host budget", client + "cpu-budget-cores dry-run memory-budget-gb memory-budget-measured"},
		{"host rebase-memory", client},
		{"host profile", client + "interactive-reserve-gb shared"},
		{"host placement", client + "last-resort"},
		{"host role", client + "role"},
		{"host clear-isolation", client},
	} {
		t.Run(tc.command, func(t *testing.T) {
			args := append(strings.Fields(tc.command), "--help")
			_, help, err := captureUsageOutput(t, args)
			if !errors.Is(err, flag.ErrHelp) {
				t.Fatalf("expected help, got %v", err)
			}
			got, want := usageFlags(help), strings.Fields(tc.flags)
			slices.Sort(want)
			if !reflect.DeepEqual(got, want) {
				t.Errorf("flags: got %v, want %v", got, want)
			}
		})
	}
	_, workerHelp, _ := captureUsageOutput(t, []string{"install", "worker", "--help"})
	_, operatorHelp, err := captureUsageOutput(t, []string{"host", "install", "worker", "--help"})
	want := append(usageFlags(workerHelp), "reserve-host-memory-gb", "reserve-memory-gb")
	slices.Sort(want)
	if got := usageFlags(operatorHelp); !errors.Is(err, flag.ErrHelp) || !reflect.DeepEqual(got, want) {
		t.Fatalf("operator flags: got %v, want %v (%v)", got, want, err)
	}
}

func usageFlags(help string) []string {
	var flags []string
	for _, line := range strings.Split(help, "\n") {
		if fields := strings.Fields(line); strings.HasPrefix(line, "  -") && len(fields) > 0 {
			flags = append(flags, strings.TrimPrefix(fields[0], "-"))
		}
	}
	return flags
}

func TestInstalledServiceCensusFlags(t *testing.T) {
	// #2464 lists the service flag names, with no deployment values. Exercise
	// the queue and both Linux worker flag shapes with disposable values.
	// --help comes last so parsing has to accept every preceding flag.
	for _, args := range [][]string{
		strings.Fields("service --config fixture.json"),
		strings.Fields("queue --service-config fixture.json --listen 127.0.0.1:0 --queue http://localhost:7331 " +
			"--db fixture.db --checkpoints checkpoints --environment-config environments.yaml --model-config models.yaml " +
			"--host-config hosts.yaml --project-config projects.yaml --deadline-loss-timeout 0s --experiment-loss-timeout 0s " +
			"--production-loss-timeout 0s --production-infrastructure-retries 2 --restart-grace 1m --file-retention 72h " +
			"--log-retention 72h --file-store files --file-store-bytes 10000 --file-store-production-reserve 0 " +
			"--upload-spool-dir uploads --upload-spool-bytes 10000 --output-delivery-root outputs"),
		strings.Fields("join --service-config fixture.json --name fixture --host-id fixture --gpu fake --device 0 " +
			"--device-settings {} --checkpoint-root checkpoints --state-dir state --job-file-root files --heartbeat 1s " +
			"--daily-use=false --desktop=true --laptop=false --cpu-budget-cores 8 --reserve-cpu-cores 2 " +
			"--host-memory-budget-gb 16 --host-memory-budget-measured=false --reserve-host-memory-gb 4 " +
			"--memory-gb 8 --memory-mode fixed --memory-ceiling-slack-gb 0 --memory-swap-max-bytes 0 " +
			"--require-memory-ceilings=false --reserve-memory-gb 0 --file-cache-bytes 10000 --log-retention 72h " +
			"--environment-cache cache --environment-cache-bytes 10000 --environment-root environments " +
			"--model-cache models --model-cache-bytes 10000 --model-root source --model-config models.yaml " +
			"--model-listen 127.0.0.1:0 --model-advertise http://localhost:7332 " +
			"--gpu-telemetry-helper /fixture/probe --native-read-root /fixture/read --secret-root secrets"),
	} {
		t.Run(args[0], func(t *testing.T) {
			_, _, err := captureUsageOutput(t, append(args, "--help"))
			if !errors.Is(err, flag.ErrHelp) {
				t.Fatalf("service argv did not parse: %v", err)
			}
		})
	}
}

func TestLegacyWorkerFlagsOnInstalledStartup(t *testing.T) {
	const fixture = "upgrade-fixture"
	config := filepath.Join(t.TempDir(), "config.json")
	if err := os.WriteFile(config, []byte(`{"role":"worker","name":"upgrade-fixture","onboarding_benchmark":false,"reserve_host_memory_gb":4,"detection":{"platform":"fake","memory_mode":"fixed","memory_gb":8}}`), 0600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("MYCE_TOKEN", "fixture-only")
	t.Setenv("MYCE_JOINING_FILE", "")
	args := []string{"join", "--service-config", config, "--name", fixture, "--gpu", "fake", "--heartbeat", "0"}
	legacy := []string{"--onboarding-benchmark", "-reserve-cpu-cores", "2", "--daily-use=false", "--memory-gb", "8"}
	_, stderr, err := captureUsageOutput(t, append(args, legacy...))
	if err == nil || err.Error() != "heartbeat must be positive" || strings.Count(stderr, legacyWorkerSettingsNotice) != 1 {
		t.Fatalf("legacy installed startup: %v, stderr %q", err, stderr)
	}
	for _, option := range legacyJoinFlags {
		_, _, err = captureUsageOutput(t, []string{"join", "--" + option + "=0"})
		if err == nil || !strings.Contains(err.Error(), "not defined: -"+option) {
			t.Fatalf("foreground accepted --%s: %v", option, err)
		}
	}
	c, err := myce.ReadServiceConfig(config)
	if err != nil {
		t.Fatal(err)
	}
	_, stderr, err = captureUsageOutput(t, args)
	if err == nil || err.Error() != "heartbeat must be positive" || strings.Count(stderr, legacyWorkerSettingsNotice) != 1 {
		t.Fatalf("legacy saved config: %v, stderr %q", err, stderr)
	}
	for _, arg := range c.Args() {
		option, _, _ := strings.Cut(strings.TrimPrefix(arg, "--"), "=")
		if strings.HasPrefix(arg, "--") && slices.Contains(legacyJoinFlags, option) {
			t.Fatalf("new service emits %q", arg)
		}
	}
}
