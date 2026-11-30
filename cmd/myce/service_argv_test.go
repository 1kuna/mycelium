package main

import (
	"context"
	"encoding/json"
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
		"--reserve-host-memory-gb 4 --heartbeat 1s --device 0 --model-config models.yaml")
	multiDeviceWorker := strings.Fields(worker + "--model-listen :0 --model-advertise http://model.invalid --secret-root secrets " +
		"--daily-use=false --laptop=false --desktop=false " + strings.Repeat("--native-read-root /fixture/input ", 14) +
		"--log-retention 72h --host-memory-budget-measured --host-id fixture --reserve-host-memory-gb 4 " +
		"--heartbeat 1s --require-memory-ceilings --model-config models.yaml")
	binary := devTestBinary(t)
	for _, tc := range []struct {
		name, role string
		override   []string
	}{
		{"linux queue", "queue", queue},
		{"linux card worker", "worker", cardWorker},
		{"linux multi-device worker", "worker", multiDeviceWorker},
		{"mac workers", "worker", nil},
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
				// Help is parsed after every deployed option and before service startup.
				args = append(args, "--help")
			}
			ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
			defer cancel()
			cmd := exec.CommandContext(ctx, binary, args...)
			cmd.Dir = root
			output, err := cmd.CombinedOutput()
			if strings.Contains(string(output), token) {
				t.Fatal("service exposed credentials")
			}
			if len(tc.override) == 0 {
				if err == nil || !strings.Contains(string(output), "heartbeat must be positive") {
					t.Fatalf("expected the disposable worker to reach startup validation: %v\n%s", err, output)
				}
			} else if err != nil || !strings.Contains(string(output), "Usage of myce "+tc.override[0]) {
				t.Fatalf("installed service argv failed to reach runtime help: %v\n%s", err, output)
			}
		})
	}
}
