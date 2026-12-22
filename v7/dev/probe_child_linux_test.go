package dev

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/env"
	"mycelium/v7/runtime"
)

func TestDevViewProbeCancellation(t *testing.T) {
	root := t.TempDir()
	t.Chdir(root)
	t.Setenv("PATH", root+":"+os.Getenv("PATH"))
	if err := syscall.Mkfifo("started", 0600); err != nil {
		t.Fatal(err)
	}
	ready, err := os.OpenFile("started", os.O_RDWR|syscall.O_NONBLOCK, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer ready.Close()
	// Hold the real child in its reflink command until cancellation.
	if err := os.WriteFile("cp", []byte("#!/bin/sh\nprintf x > started\nexec sleep 30\n"), 0700); err != nil {
		t.Fatal(err)
	}
	p := volumeProbe{Runner: runtime.Config{Disposable: true, EnvironmentCache: root},
		View: &env.ViewProbe{CacheRoot: root, ViewRoot: filepath.Join(root, "view"), Isolation: "sandboxed"}}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- probeVolume(ctx, p) }()
	if err := ready.SetReadDeadline(time.Now().Add(10 * time.Second)); err != nil {
		t.Fatal(err)
	}
	if _, err := ready.Read(make([]byte, 1)); err != nil {
		t.Fatal(err)
	}
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("view probe ignored cancellation")
	}
	// Refusing both reflink and the overlay must still permit fallback.
	if err := os.WriteFile("cp", []byte("#!/bin/sh\nexit 1\n"), 0700); err != nil {
		t.Fatal(err)
	}
	p.View.ViewLeaseRoot = filepath.Join(root, "missing")
	if err := probeVolume(t.Context(), p); !errors.Is(err, contract.ErrPublicViewUnavailable) {
		t.Fatalf("probe lost fallback: %v", err)
	}
	for _, dir := range []string{root, filepath.Join(root, "builds")} {
		if left := mustGlob(t, filepath.Join(dir, ".view-probe-*")); len(left) != 0 {
			t.Fatalf("probe left temporary directories: %v", left)
		}
	}
}
