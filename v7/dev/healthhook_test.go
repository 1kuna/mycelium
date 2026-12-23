//go:build darwin || linux

package dev

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"mycelium/v7/client"
	"mycelium/v7/contract"
	"mycelium/v7/install"
)

func TestInstalledHealthHookReachesTheQueue(t *testing.T) {
	t.Setenv(contract.EnvToken, "fleet-secret-token-abc")
	root := t.TempDir()
	home, _ := os.UserHomeDir()
	base := filepath.Join(root, home, ".local", "share", "mycelium", "queue")
	calls := filepath.Join(root, "calls")
	hook := filepath.Join(root, "notify")
	if err := os.WriteFile(hook, []byte("#!/bin/sh\necho \"$@\" >> "+calls+"\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	var out, errOut bytes.Buffer
	if code := install.Main([]string{"install", "queue", "--root", root, "--listen", "127.0.0.1:0", "--health-hook", hook}, &out, &errOut); code != 0 {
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
