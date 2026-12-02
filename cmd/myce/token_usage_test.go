package main

import (
	"errors"
	"flag"
	"fmt"
	"mycelium/internal/cli"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"mycelium/internal/myce"
)

func TestCommandUsageDoesNotExposeSecrets(t *testing.T) {
	const token = "test-secret-123"
	const invitationToken = "test-invitation-secret-456"
	t.Setenv("MYCE_TOKEN", token)
	t.Setenv("MYCE_QUEUE", "http://127.0.0.1:1")
	invitation := filepath.Join(t.TempDir(), "joining.json")
	if err := os.WriteFile(invitation, []byte(`{"version":1,"fingerprint":"`+strings.Repeat("0", 64)+`","token":"`+invitationToken+`"}`), 0600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("MYCE_JOINING_FILE", invitation)
	// Include every command and nested action, including commands sharing a FlagSet.
	commands := []string{
		"queue", "join", "leave", "submit", "run", "usage", "status", "logs", "cancel", "dev",
		"disable", "enable", "detect", "service", "wait", "job resize",
		"invite", "install worker", "install queue", "uninstall",
		"file put", "file get", "model fetch", "model sync", "fleet lease", "credential issue",
		"extension add", "extension list", "extension setup", "extension check",
		"host off", "host on", "host status", "host budget",
		"host drain", "host disable", "host resume", "host device disable",
		"exclude add", "exclude remove", "exclude list", "device clear-quarantine", "reserve add",
	}
	removedHostControl := map[string]bool{"disable": true, "enable": true, "host drain": true, "host disable": true, "host resume": true,
		"host device disable": true, "exclude add": true, "exclude remove": true, "exclude list": true, "device clear-quarantine": true}
	for _, command := range commands {
		for _, option := range []string{"-h", "--help", "--unknown-flag"} {
			t.Run(command+"/"+option, func(t *testing.T) {
				args := append(strings.Fields(command), option)
				stdout, stderr, err := captureUsageOutput(t, args)
				for _, output := range []string{stdout, stderr} {
					if strings.Contains(output, token) || strings.Contains(output, invitationToken) {
						t.Fatal("credential exposed in command output")
					}
				}
				// Removed under MY-69: refused by name, whatever the flags.
				code := map[string]string{"model": "model_endpoint_removed", "fleet": "production_lease_removed", "credential": "scoped_credential_removed", "reserve": "reservation_removed"}[args[0]]
				if removedHostControl[command] {
					code = "host_control_removed"
				}
				if code != "" {
					var removed *myce.HTTPError
					if !errors.As(err, &removed) || removed.Code != code {
						t.Fatalf("expected %s, got %v", code, err)
					}
					return
				}
				waitHelp := command == "wait" && option != "--unknown-flag"
				if err == nil && !waitHelp {
					t.Fatal("expected help or flag error")
				}
				if option != "--unknown-flag" && !waitHelp && !errors.Is(err, flag.ErrHelp) {
					t.Fatalf("expected ErrHelp, got %T", err)
				}
				if !strings.Contains(stdout+stderr, "Usage of ") && !strings.Contains(stdout+stderr, "Usage: myce wait ") {
					t.Fatal("command did not render flag usage")
				}
			})
		}
	}
}

// Temp files avoid blocking on a pipe when a command prints a large FlagSet.
func captureUsageOutput(t *testing.T, args []string) (string, string, error) {
	t.Helper()
	return captureCLIOutput(t, func() error { return cli.Run(args) })
}

func captureJoiningOutput(t *testing.T, command func() error) string {
	t.Helper()
	out, _, err := captureCLIOutput(t, command)
	if err != nil {
		t.Fatal(err)
	}
	return out
}

func captureCLIOutput(t *testing.T, command func() error) (string, string, error) {
	t.Helper()
	var files [2]*os.File
	for i := range files {
		f, err := os.CreateTemp(t.TempDir(), "output")
		if err != nil {
			t.Fatal(err)
		}
		defer f.Close()
		files[i] = f
	}
	stdout, stderr := os.Stdout, os.Stderr
	os.Stdout, os.Stderr = files[0], files[1]
	defer func() { os.Stdout, os.Stderr = stdout, stderr }()
	err := command()
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
	}
	var output [2]string
	for i, f := range files {
		data, readErr := os.ReadFile(f.Name())
		if readErr != nil {
			t.Fatal(readErr)
		}
		output[i] = string(data)
	}
	return output[0], output[1], err
}

// install --model-config keeps its typed refusal; the flag package would
// otherwise flatten it into a plain invalid-value error.
func TestInstallModelConfigIsRefusedByName(t *testing.T) {
	_, _, err := captureUsageOutput(t, []string{"install", "worker", "--model-config", "models.yaml"})
	var removed *myce.HTTPError
	if !errors.As(err, &removed) || removed.Code != "model_endpoint_removed" {
		t.Fatalf("install --model-config = %v, want model_endpoint_removed", err)
	}
}
