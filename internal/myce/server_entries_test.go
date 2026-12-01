package myce

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"gopkg.in/yaml.v3"
)

// This real subprocess emits its secret on both streams and checks both the
// literal env map and fleet-token exclusion before it can become healthy.
func TestEntrySecretChild(t *testing.T) {
	if os.Getenv("ENTRY_CHILD") != "1" {
		return
	}
	if os.Getenv("MYCE_TOKEN") != "" || os.Getenv("ENTRY_LITERAL") != "literal-value" || os.Getenv("ENTRY_SECRET") != "fake-local-credential-68" {
		os.Exit(9)
	}
	fmt.Fprint(os.Stdout, os.Getenv("ENTRY_SECRET"))
	fmt.Fprint(os.Stderr, os.Getenv("ENTRY_SECRET"))
	if os.Getenv("ENTRY_FAIL") == "1" {
		os.Exit(7)
	}
	if err := http.ListenAndServe("127.0.0.1:"+os.Args[len(os.Args)-1], http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {})); err != nil {
		os.Exit(8)
	}
	os.Exit(0)
}
func TestEntrySecretsStayLocalAndEnvReachesProcess(t *testing.T) {
	const secret = "fake-local-credential-68"
	t.Setenv("MYCE_TOKEN", "fake-fleet-credential-68")
	root := t.TempDir()
	if err := os.Chmod(root, 0700); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(root, "service-credential")
	if err := os.WriteFile(path, []byte(secret+"\n"), 0600); err != nil {
		t.Fatal(err)
	}
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	model := Model{Name: "test", Engine: "server", Path: "unused", MemoryGB: 1, Platforms: []string{"fake"}, StartCommand: []string{exe, "-test.run=^TestEntrySecretChild$", "--", "{port}"}, HealthURL: "http://127.0.0.1:{port}/health", Logs: "none", Env: map[string]string{"ENTRY_CHILD": "1", "ENTRY_LITERAL": "literal-value"}, SecretEnv: map[string]string{"ENTRY_SECRET": "service-credential"}, secretRoot: root, ReadyTimeout: testWaitTimeout}
	dir := t.TempDir()
	for _, fail := range []bool{false, true} {
		if fail {
			model.Env["ENTRY_FAIL"] = "1"
		}
		engine := NewModelEngine(model, dir, RealClock{})
		ctx, cancel := context.WithTimeout(context.Background(), testWaitTimeout)
		err := engine.Load(ctx, model)
		cancel()
		if fail && err == nil || !fail && err != nil {
			t.Fatalf("load outcome (failure=%v): %v", fail, err)
		}
		if err != nil && strings.Contains(err.Error(), secret) {
			t.Fatal("secret in load error")
		}
		if err := engine.Unload(); err != nil {
			t.Fatal(err)
		}
	}
	// Queue catalog, persisted SQLite state, status and usage contain references
	// only. Private runtime launch fields are omitted from JSON/YAML.
	q, clock, m := modelFixture(t)
	model.SizeBytes = 1
	model.SHA256 = strings.Repeat("0", 64)
	if err := q.ConfigureModels(ModelConfig{Idle: time.Minute, Wait: time.Minute, Models: []Model{model}}); err != nil {
		t.Fatal(err)
	}
	m.ModelConfigHash = modelConfigHash(q.models)
	check(t, q, m, nil)
	clock.Advance(time.Second)
	q.Tick()
	snapshot, err := q.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	usage, err := q.Usage(time.Time{})
	if err != nil {
		t.Fatal(err)
	}
	data, _ := json.Marshal([]any{q.models, q.s, snapshot, usage})
	yml, _ := yaml.Marshal(model)
	if bytes.Contains(data, []byte(secret)) || bytes.Contains(yml, []byte(secret)) || bytes.Contains(data, []byte(root)) {
		t.Fatal("local secret/path serialized")
	}
	var persisted []byte
	if err := q.db.QueryRow("SELECT data FROM queue WHERE id=1").Scan(&persisted); err != nil {
		t.Fatal(err)
	}
	decoded, decodeErr := readQueueState(q.db, persisted)
	if decodeErr != nil {
		t.Fatal(decodeErr)
	}
	persisted = decoded
	if bytes.Contains(persisted, []byte(secret)) {
		t.Fatal("secret persisted in queue")
	}
	var logs int
	if err := q.db.QueryRow("SELECT count(*) FROM logs").Scan(&logs); err != nil || logs != 0 {
		t.Fatal("unexpected queue logs", err, logs)
	}
	if err := filepath.WalkDir(dir, func(path string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			return nil
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		if bytes.Contains(data, []byte(secret)) || strings.HasSuffix(path, ".log") {
			t.Fatal("secret output retained")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	for _, mode := range []os.FileMode{0644, 0600} {
		if err := os.Chmod(path, mode); err != nil {
			t.Fatal(err)
		}
		if mode == 0600 {
			if err := os.WriteFile(path, []byte("fake-fleet-credential-68"), 0600); err != nil {
				t.Fatal(err)
			}
		}
		if _, _, _, _, err := serverCommand(model, 1234); err == nil || strings.Contains(err.Error(), secret) {
			t.Fatal("unsafe secret accepted or exposed")
		}
	}
}
