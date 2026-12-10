//go:build darwin || linux

package dev

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"mycelium/v7/client"
	"mycelium/v7/contract"
	"mycelium/v7/install"
)

// An in-place swap of an r6.77 worker whose fleet token came from an
// environment file outside Mycelium's folders keeps that file hidden from
// jobs, and so are the credential files a co-installed r6.77 queue names
// (r6.77 hid the configured paths of both roles).
func TestHiddenCoversLegacyCredentialFiles(t *testing.T) {
	t.Setenv(contract.EnvToken, "")
	root := t.TempDir()
	home, _ := os.UserHomeDir()
	base := filepath.Join(root, home, ".local", "share", "mycelium")
	write := func(path string, body []byte) {
		os.MkdirAll(filepath.Dir(path), 0o700)
		if err := os.WriteFile(path, body, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	fleetEnv := filepath.Join(root, "etc", "fleet.env")
	queueEnv := filepath.Join(root, "opt", "queue.env")
	secrets := filepath.Join(root, "var", "secrets")
	password := filepath.Join(root, "var", "authority.pass")
	write(fleetEnv, client.CredentialsText("fleet-secret-token-abc", "http://127.0.0.1:1"))
	write(queueEnv, client.CredentialsText("fleet-secret-token-abc", "http://127.0.0.1:1"))
	write(filepath.Join(secrets, "hf_token"), []byte("hf-secret"))
	write(password, []byte("pg-secret"))
	config := func(role string, extra map[string]any) {
		c := map[string]any{"role": role, "host_id": "h1", "state_dir": filepath.Join(base, role, "state"), "queue": "http://127.0.0.1:1"}
		for k, v := range extra {
			c[k] = v
		}
		data, _ := json.Marshal(c)
		write(filepath.Join(base, role, "config.json"), data)
	}
	config("worker", map[string]any{"environment_file": fleetEnv})
	config("queue", map[string]any{"environment_file": queueEnv, "secret_root": secrets, "shared_authority_password_file": password})

	var out, errOut bytes.Buffer
	if code := install.Main([]string{"install", "worker", "--root", root, "--role", "node"}, &out, &errOut); code != 0 {
		t.Fatalf("install exit %d: %s", code, errOut.String())
	}
	cfg, err := client.ReadInstalled(filepath.Join(base, "worker", "config.json"))
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Contains(cfg.Hidden, fleetEnv) {
		t.Fatalf("the installed config dropped the legacy environment file: %v", cfg.Hidden)
	}
	roots, protected := hiddenPaths(filepath.Join(root, home), cfg)
	for _, want := range []string{fleetEnv, queueEnv, secrets, password, cfg.Credentials} {
		if !slices.Contains(protected, want) {
			t.Errorf("%s is missing from protected credentials: %v", want, protected)
		}
	}
	if !slices.Contains(roots, base) {
		t.Errorf("%s is missing from hidden roots: %v", base, roots)
	}
}
