//go:build darwin || linux

package dev

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"mycelium/v7/client"
	"mycelium/v7/contract"
	"mycelium/v7/cutover"
	"mycelium/v7/install"
)

// The health hook an r6.77 queue's unit set in a drop-in reaches the v7
// queue an in-place install leaves, which checks it at start.
func TestDropInHealthHookReachesTheQueue(t *testing.T) {
	t.Setenv(contract.EnvToken, "")
	root := t.TempDir()
	home, _ := os.UserHomeDir()
	base := filepath.Join(root, home, ".local", "share", "mycelium", "queue")
	os.MkdirAll(filepath.Join(base, "state"), 0o700)
	os.WriteFile(filepath.Join(base, "config.json"), []byte(`{"role":"queue","host_id":"q1","state_dir":"`+filepath.Join(base, "state")+`","db":"`+filepath.Join(base, "state", "myce.db")+`","credentials":"`+filepath.Join(base, "credentials.json")+`","listen":"127.0.0.1:0"}`), 0o600)
	os.WriteFile(filepath.Join(base, "credentials.json"), client.CredentialsText("fleet-secret-token-abc", "http://127.0.0.1:1"), 0o600)
	calls := filepath.Join(root, "calls")
	hook := filepath.Join(root, "notify")
	os.WriteFile(hook, []byte("#!/bin/sh\necho \"$@\" >> "+calls+"\n"), 0o755)
	dropIns := filepath.Join(root, home, ".config", "systemd", "user", "myce-queue.service.d")
	os.MkdirAll(dropIns, 0o700)
	os.WriteFile(filepath.Join(dropIns, "health.conf"), []byte("[Service]\nEnvironment=MYCE_HEALTH_NOTIFY="+hook+"\n"), 0o600)

	staged := filepath.Join(root, "staged", "queue.db")
	os.MkdirAll(filepath.Dir(staged), 0o700)
	rep, err := cutover.Import("../cutover/testdata/r677.jsonl", staged, contract.NewFakeClock(time.Now()))
	if err != nil {
		t.Fatal(err)
	}
	// r6.77's store holds the paused production job's checkpoint (fixture
	// digests), which the seal requires.
	from := t.TempDir()
	os.MkdirAll(filepath.Join(from, "blobs"), 0o700)
	for _, data := range []string{"ckpt!", "gen"} {
		s := sha256.Sum256([]byte(data))
		os.WriteFile(filepath.Join(from, "blobs", hex.EncodeToString(s[:])), []byte(data), 0o600)
	}
	if err := cutover.CopyBlobs(&rep, from, filepath.Dir(staged)); err != nil {
		t.Fatal(err)
	}
	if err := cutover.Seal(rep, staged); err != nil {
		t.Fatal(err)
	}
	os.WriteFile(filepath.Join(filepath.Dir(staged), ".myce-format"), []byte(contract.StateFormat+"\n"), 0o600) // as the cutover tool does
	var out, errOut bytes.Buffer
	if code := install.Main([]string{"install", "queue", "--root", root, "--db", staged}, &out, &errOut); code != 0 {
		t.Fatalf("install exit %d: %s", code, errOut.String())
	}
	cfg, err := client.ReadInstalled(filepath.Join(base, "config.json"))
	if err != nil {
		t.Fatal(err)
	}
	q, err := NewQueue(QueueConfig{DB: cfg.DB, Clock: contract.SystemClock{}, Hook: cfg.HealthHook})
	if err != nil {
		t.Fatal(err)
	}
	defer q.Close()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- q.Run(ctx) }()
	deadline := time.Now().Add(10 * time.Second)
	for {
		data, _ := os.ReadFile(calls)
		if strings.Contains(string(data), "--check") {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("the queue never ran the carried hook %q", cfg.HealthHook)
		}
		time.Sleep(20 * time.Millisecond)
	}
	cancel()
	<-done
}
