package main

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"mycelium/internal/myce"
)

func TestOnboardingSelectsOnlyClusterNAS(t *testing.T) {
	for _, mode := range []string{"one", "none", "two", "override"} {
		t.Run(mode, func(t *testing.T) {
			// A legitimate local path can contain "private"; confidentiality
			// assertions must identify the injected mount password itself.
			home := filepath.Join(t.TempDir(), "private")
			if err := os.Mkdir(home, 0700); err != nil {
				t.Fatal(err)
			}
			first, second := filepath.Join(home, "mounted first"), filepath.Join(home, "mounted second")
			for _, mount := range []string{first, second} {
				if err := os.Mkdir(mount, 0700); err != nil {
					t.Fatal(err)
				}
			}
			trust, err := myce.LoadJoiningIdentity(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			listener, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			server, _, err := myce.ServeJoining(listener, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(http.StatusOK)
			}), trust)
			if err != nil {
				listener.Close()
				t.Fatal(err)
			}
			defer server.Close()
			address := "https://" + listener.Addr().String()
			identity := fmt.Sprintf("%x", sha256.Sum256([]byte("smb://storage.invalid/share")))
			authority := map[string]any{"version": 1, "fingerprint": trust.Fingerprint(), "token": "fixture", "address": address, "nas_identity": map[string]string{"fingerprint": identity, "checkpoint_path": "mycelium/checkpoints"}}
			path := filepath.Join(home, "invitation.json")
			data, _ := json.Marshal(authority)
			if err := os.WriteFile(path, data, 0600); err != nil {
				t.Fatal(err)
			}
			const password = "private-mount-password-marker"
			inventory := "//fixture:" + password + "@storage.invalid/share on " + first + " (smbfs, nodev)\n"
			if mode == "none" {
				inventory = "//storage.invalid/other on " + first + " (smbfs, nodev)\n"
			}
			if mode == "two" || mode == "override" {
				inventory += "//different-user@storage.invalid/share on " + second + " (smbfs, nodev)\n"
			}
			p := myce.MachineProbe{OS: "darwin", Arch: "arm64", Command: func(_ context.Context, name string, _ ...string) ([]byte, error) {
				if name == "launchctl" {
					return nil, nil
				}
				if name != "myce:mounts-nowait" {
					t.Fatalf("unexpected command %s", name)
				}
				return []byte(inventory), nil
			}}
			args := []string{"install", "worker", "--gpu", "cpu", "--joining-file", path, "--queue", address, "--dry-run", "--environment-cache-bytes", "1048576"}
			if mode == "override" {
				args = append(args, "--nas", second)
			}
			var result error
			output := captureJoiningOutput(t, func() error { result = setupCommandWithProbe(args, p, home); return nil })
			if mode == "two" {
				if result == nil || !strings.Contains(result.Error(), "nas_identity_ambiguous") || !strings.Contains(result.Error(), "--nas") {
					t.Fatalf("expected ambiguous selection with override hint: %v", result)
				}
				if strings.Contains(result.Error(), password) {
					t.Fatal("mount credentials disclosed")
				}
				return
			}
			if result != nil {
				t.Fatal(result)
			}
			if mode == "none" {
				if !strings.Contains(output, "NAS: \nCheckpoint root: \n") || strings.Contains(output, first) {
					t.Fatal("worker without a matching mount must use no NAS")
				}
				return
			}
			want := first
			if mode == "override" {
				want = second
			}
			for _, line := range []string{"NAS: " + want + "\n", "Checkpoint root: " + filepath.Join(want, "mycelium", "checkpoints") + "\n", "--model-root " + filepath.Join(want, "mycelium", "models"), "--job-file-root " + want} {
				if !strings.Contains(output, line) {
					t.Fatalf("selected wrong storage; missing %q in %s", line, output)
				}
			}
			if strings.Contains(output, password) {
				t.Fatal("mount credentials disclosed")
			}
		})
	}
}
