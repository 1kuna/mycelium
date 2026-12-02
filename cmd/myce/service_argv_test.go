package main

import (
	"context"
	"encoding/json"
	"fmt"
	"mycelium/internal/cli"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"mycelium/internal/myce"
)

func TestInstalledServiceArgv(t *testing.T) {
	// Effective systemd ExecStart and launchd ProgramArguments, 2026-11-30.
	// Keep order, repeated flags and boolean spelling. Deployment values and
	// credentials are replaced with local fixture values.
	queue := strings.Fields("queue --listen :0 --db fixture.db --checkpoints checkpoints --queue http://queue.invalid " +
		"--service-config CONFIG --log-retention 72h --file-retention 72h --file-store-bytes 10000 " +
		"--file-store-production-reserve 0 --project-config projects.yaml --host-config hosts.yaml --upload-spool-dir spool " +
		"--file-store files --output-delivery-root outputs --upload-spool-bytes 10000 --restart-grace 1m " +
		"--production-infrastructure-retries 2 --production-loss-timeout 0s --deadline-loss-timeout 0s " +
		"--experiment-loss-timeout 0s --model-config models.yaml --environment-config environments.yaml")
	worker := "join --reserve-cpu-cores 2 --cpu-budget-cores 8 --host-memory-budget-gb 16 " +
		"--memory-ceiling-slack-gb 0 --memory-swap-max-bytes 0 --name fixture --gpu fake --memory-mode fixed " +
		"--memory-gb 8 --reserve-memory-gb 0 --state-dir state --checkpoint-root checkpoints --job-file-root files " +
		"--model-root models --model-cache model-cache --model-cache-bytes 10000 --environment-root environments " +
		"--environment-cache environment-cache --environment-cache-bytes 10000 "
	cardWorker := strings.Fields(worker + "--file-cache-bytes 10000 --gpu-telemetry-helper /fixture/probe " +
		"--daily-use=false --laptop=false --desktop=false --device-settings {} --log-retention 72h --host-id fixture " +
		"--reserve-host-memory-gb 4 --heartbeat 1s --device 0 --model-config models.yaml --environment-config environments.yaml")
	multiDeviceWorker := strings.Fields(worker + "--model-listen :0 --model-advertise http://model.invalid --secret-root secrets " +
		"--daily-use=false --laptop=false --desktop=false " + strings.Repeat("--native-read-root /fixture/input ", 14) +
		"--log-retention 72h --host-memory-budget-measured --host-id fixture --reserve-host-memory-gb 4 " +
		"--heartbeat 1s --require-memory-ceilings --model-config models.yaml --environment-config environments.yaml")
	binary := devTestBinary(t)
	for _, tc := range []struct {
		name, role string
		override   []string
	}{
		{"linux queue", "queue", queue},
		{"linux card worker", "worker", cardWorker},
		{"linux multi-device worker", "worker", multiDeviceWorker},
		{"mac worker 1", "worker", nil},
		{"mac worker 2", "worker", nil},
		{"mac worker 3", "worker", nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := t.TempDir()
			config := filepath.Join(root, "config.json")
			env := filepath.Join(root, "authority")
			const token = "local-service-fixture-credential"
			if err := os.WriteFile(env, []byte("MYCE_TOKEN="+token+"\nMYCE_QUEUE=http://queue.invalid\n"), 0600); err != nil {
				t.Fatal(err)
			}
			c := myce.ServiceConfig{
				Config: config, EnvironmentFile: env, Role: tc.role, Name: "fixture", HostID: "fixture",
				State: root, Heartbeat: -time.Second,
				Detection: myce.Detection{Platform: "fake", MemoryMode: "fixed", MemoryGB: 8},
			}
			data, err := json.Marshal(c)
			if err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(config, data, 0600); err != nil {
				t.Fatal(err)
			}
			args := []string{"service", "--config", config}
			if len(tc.override) > 0 {
				args = append(args, "--")
				for _, value := range tc.override {
					if value == "CONFIG" {
						value = config
					}
					args = append(args, value)
				}
			}
			ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
			defer cancel()
			cmd := exec.CommandContext(ctx, binary, args...)
			cmd.Dir = root
			output, err := cmd.CombinedOutput()
			if strings.Contains(string(output), token) {
				t.Fatal("service exposed credentials")
			}
			// The disposable config reaches validation before a listener or worker starts.
			// Flags of features removed under MY-69 (--model-config, --model-listen,
			// --model-advertise, --output-delivery-root) are accepted and ignored.
			want := "heartbeat must be positive"
			if tc.role == "queue" && len(tc.override) != 0 {
				want = "open hosts.yaml: no such file or directory"
			} else if len(tc.override) != 0 {
				want = `environment_config: queue read "environments.yaml"`
			}
			if err == nil || !strings.Contains(string(output), want) {
				t.Fatalf("installed service argv did not reach startup validation: %v\n%s", err, output)
			}
		})
	}
}

// A fresh install finds the private fleet credential file by itself, and a
// dry run changes nothing.
func TestInstallDryRunLeavesMachineAlone(t *testing.T) {
	home := t.TempDir()
	t.Setenv("MYCE_TOKEN", "")
	credential := filepath.Join(home, ".config", "myce", "fleet.env")
	if err := os.MkdirAll(filepath.Dir(credential), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(credential, []byte("MYCE_TOKEN=fixture\nMYCE_QUEUE=http://queue.invalid\n"), 0600); err != nil {
		t.Fatal(err)
	}
	probe := myce.MachineProbe{OS: "linux", Arch: "arm64", Command: func(_ context.Context, name string, args ...string) ([]byte, error) {
		if name == "systemctl" && len(args) >= 2 && args[0] == "--user" {
			switch args[1] {
			case "show", "show-environment", "is-active":
				return nil, nil
			}
		}
		if name == "loginctl" && len(args) > 0 && args[0] == "show-user" {
			return []byte("yes"), nil
		}
		if name == "cat" && len(args) == 1 && args[0] == "/proc/mounts" {
			return []byte("fixture " + home + " nfs rw 0 0\n"), nil
		}
		if name == "myce:mounts-nowait" {
			return []byte("fixture:/nas on " + home + " (nfs)\n"), nil
		}
		return nil, fmt.Errorf("unexpected preview probe %s", name)
	}}
	nas := filepath.Join(home, "nas")
	plan := func(extra ...string) string {
		return captureJoiningOutput(t, func() error {
			return cli.RunSetupWithInstaller(append([]string{"install", "queue", "--nas", nas, "--dry-run"}, extra...),
				probe, home, myce.LookupWorkerAccount,
				func(context.Context, myce.ServiceConfig, string, string, func(context.Context, string, ...string) ([]byte, error)) error {
					t.Fatal("dry run reached activation")
					return nil
				})
		})
	}
	if out := plan(); !strings.Contains(out, "EnvironmentFile="+credential) {
		t.Fatalf("install plan did not use the fleet credential file:\n%s", out)
	}
	const queueURL = "https://fixture-user:fixture-password@queue.invalid/base?access_token=fixture-query#fixture-fragment"
	const displayURL = "https://queue.invalid/base"
	hasPrivateURL := func(out string) bool {
		return strings.Contains(out, "fixture-user") || strings.Contains(out, "fixture-password") ||
			strings.Contains(out, "fixture-query") || strings.Contains(out, "fixture-fragment")
	}
	checkPreview := func(out string) {
		t.Helper()
		if strings.Count(out, displayURL) != 3 || hasPrivateURL(out) {
			t.Fatal("install preview must redact credentials in the queue summary, command and unit")
		}
	}
	checkPreview(plan("--queue", queueURL))
	// A fresh shared-queue member takes the cutover's file store and checkpoint
	// root, which the member refuses to start without (MY-40 runbook).
	store, checkpoints := filepath.Join(nas, "files"), filepath.Join(nas, "cutover-checkpoints")
	out := plan("--file-store", store, "--checkpoints", checkpoints,
		"--shared-authority", "host=db.invalid dbname=queue user=member", "--shared-authority-password-file", filepath.Join(nas, "password"))
	for _, want := range []string{"--file-store " + store, "--checkpoints " + checkpoints, "--shared-authority host=db.invalid"} {
		if !strings.Contains(out, want) {
			t.Fatalf("member plan lacks %q:\n%s", want, out)
		}
	}
	if entries, err := os.ReadDir(home); err != nil || len(entries) != 1 {
		t.Fatal("dry run changed the installation root", err)
	}

	saved, err := myce.PlanInstall("queue", home, "", nas, queueURL, "fixture", myce.Detection{OS: probe.OS, Arch: probe.Arch})
	if err != nil {
		t.Fatal(err)
	}
	saved.EnvironmentFile = credential
	if err := os.MkdirAll(filepath.Dir(saved.Config), 0700); err != nil {
		t.Fatal(err)
	}
	data, err := json.Marshal(saved)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(saved.Config, data, 0600); err != nil {
		t.Fatal(err)
	}
	checkPreview(plan())
	t.Setenv("MYCE_PROJECT_TOKEN_FILE", "")
	t.Setenv("MYCE_DEV_SESSION_ROOT", "")
	t.Setenv("MYCE_QUEUE", "")
	t.Setenv("MYCE_TOKEN", "synthetic-fleet-fixture")
	out, stderr, err := captureUsageOutput(t, []string{"status", "--json", "--config", saved.Config})
	if err == nil || !strings.Contains(err.Error(), "without credentials") || hasPrivateURL(out+stderr) {
		t.Fatal("status must reject the saved credential-bearing URL without displaying it")
	}
	local, err := json.Marshal((myce.ClientAuthority{}).StatusLocal(queueURL))
	if err != nil || !strings.Contains(string(local), displayURL) || hasPrivateURL(string(local)) {
		t.Fatal("local status JSON must redact queue URL credentials")
	}

}
