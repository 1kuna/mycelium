package main

import (
	"errors"
	"flag"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"mycelium/internal/command"
	"mycelium/internal/myce"
)

func TestCommandUsageDoesNotExposeSecrets(t *testing.T) {
	const token = "test-secret-123"
	const invitationToken = "test-invitation-secret-456"
	t.Setenv("MYCE_TOKEN", token)
	t.Setenv("MYCE_QUEUE", "http://127.0.0.1:1")
	invitation := filepath.Join(t.TempDir(), "joining.json")
	requireNoError(t, os.WriteFile(invitation, []byte(`{"version":1,"fingerprint":"`+strings.Repeat("0", 64)+`","token":"`+invitationToken+`"}`), 0600))
	t.Setenv("MYCE_JOINING_FILE", invitation)
	// Exercise commands with authority flags, including commands sharing a FlagSet.
	commands := []string{
		"queue", "join", "leave", "submit", "run", "status", "logs", "cancel", "dev",
		"detect", "service", "wait",
		"invite", "install worker", "install queue", "uninstall",
		"file put", "file get",
		"extension add", "extension list", "extension init", "extension check",
		"host drain", "host disable", "host resume", "host device enable", "host device disable", "host status", "host rebase-memory", "host placement",
		"host profile", "host role", "host clear-isolation",
	}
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
	t.Run("invalid host device action", func(t *testing.T) {
		stdout, stderr, err := captureUsageOutput(t, []string{"host", "device", "invalid", "--token", token})
		if command.ExitStatus(err) != 2 || strings.Contains(stdout+stderr, token) {
			t.Fatal("expected an unknown command error with the credential omitted")
		}
	})
}

// Temp files avoid blocking on a pipe when a command prints a large FlagSet.
func captureUsageOutput(t *testing.T, args []string) (string, string, error) {
	t.Helper()
	return captureCLIOutput(t, func() error { return command.Run(args) })
}

func captureJoiningOutput(t *testing.T, command func() error) string {
	t.Helper()
	out, _, err := captureCLIOutput(t, command)
	requireNoError(t, err)
	return out
}

func captureCLIOutput(t *testing.T, command func() error) (string, string, error) {
	t.Helper()
	var files [2]*os.File
	for i := range files {
		f, err := os.CreateTemp(t.TempDir(), "output")
		requireNoError(t, err)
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
		requireNoError(t, readErr)
		output[i] = string(data)
	}
	return output[0], output[1], err
}

func TestFleetCredentialWithProjectShapeReachesQueue(t *testing.T) {
	t.Setenv("MYCE_DEV_SESSION_ROOT", "")
	token := "myce_project_" + strings.Repeat("A", 43)
	q, err := myce.Open(t.TempDir()+"/queue.db", t.TempDir(), myce.RealClock{})
	if err != nil {
		t.Fatal(err)
	}
	defer q.Close()
	server := httptest.NewServer((myce.API{Queue: q, Token: token}).Handler())
	defer server.Close()
	raw := myce.Client{URL: server.URL, Token: token}
	if err := raw.Call(t.Context(), http.MethodGet, "/api/policy", nil, nil); err != nil {
		t.Fatalf("the queue didn't accept its own configured credential: %v", err)
	}
	t.Setenv("MYCE_QUEUE", server.URL)
	t.Setenv("MYCE_TOKEN", token)
	t.Setenv("MYCE_JOINING_FILE", "")
	_, _, err = captureUsageOutput(t, []string{"policy", "get"})
	if err != nil {
		t.Fatalf("raw client HTTP request passed; CLI refused the same configured fleet token: %v", err)
	}
}
