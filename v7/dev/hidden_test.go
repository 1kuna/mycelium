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
	"mycelium/v7/worker"
)

// A reinstall keeps the previous worker credential hidden from jobs after
// writing the current credential. The worker also protects credentials
// named in a co-installed queue's legacy configuration.
func TestHiddenCoversPreviousWorkerAndQueueCredentials(t *testing.T) {
	t.Setenv(contract.EnvToken, "")
	t.Setenv(contract.EnvQueue, "")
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
	workerConfig, err := json.Marshal(contract.NodeConfig{
		Host: "h1", Queue: "http://127.0.0.1:1", Credentials: fleetEnv,
	})
	if err != nil {
		t.Fatal(err)
	}
	write(filepath.Join(base, "worker", "config.json"), workerConfig)
	queue, err := json.Marshal(map[string]string{
		"environment_file": queueEnv, "secret_root": secrets, "shared_authority_password_file": password,
	})
	if err != nil {
		t.Fatal(err)
	}
	write(filepath.Join(base, "queue", "config.json"), queue)

	var out, errOut bytes.Buffer
	if code := install.Main([]string{"install", "worker", "--root", root, "--role", "node"}, &out, &errOut); code != 0 {
		t.Fatalf("install exit %d: %s", code, errOut.String())
	}
	cfg, err := client.ReadInstalled(filepath.Join(base, "worker", "config.json"))
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Contains(cfg.Hidden, fleetEnv) {
		t.Fatalf("the reinstall dropped the previous credential: %v", cfg.Hidden)
	}
	roots, protected := worker.HiddenPaths(filepath.Join(root, home), cfg)
	for _, want := range []string{fleetEnv, queueEnv, secrets, password, cfg.Credentials} {
		if !slices.Contains(protected, want) {
			t.Errorf("%s is missing from protected credentials: %v", want, protected)
		}
	}
	if !slices.Contains(roots, base) {
		t.Errorf("%s is missing from hidden roots: %v", base, roots)
	}
}
