package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/install"
	"mycelium/v7/store"
	"mycelium/v7/worker"
)

func TestStartupCheckTreatsUnconfirmedExitAsRetryable(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("shell fixture")
	}
	path := filepath.Join(t.TempDir(), "candidate")
	if err := os.WriteFile(path, []byte("#!/bin/sh\necho private-fixture >&2\nexit 1\n"), 0700); err != nil {
		t.Fatal(err)
	}
	err := checkStart("join", nil)(t.Context(), path)
	if err == nil || errors.Is(err, worker.ErrReleaseRefused) || strings.Contains(err.Error(), "private-fixture") {
		t.Fatalf("unconfirmed check leaked diagnostics or stopped retries: %v", err)
	}
}

func TestStartupCheckValidatesQueueJoiningAddress(t *testing.T) {
	root := t.TempDir()
	if _, _, err := install.TemporaryIdentity(root); err != nil {
		t.Fatal(err)
	}
	db, creds, config := filepath.Join(root, "queue.db"), filepath.Join(root, "credentials"), filepath.Join(root, "config.json")
	raw, err := json.Marshal(contract.NodeConfig{DB: db, Credentials: creds, JoiningListen: "invalid"})
	if err != nil {
		t.Fatal(err)
	}
	for path, data := range map[string][]byte{db: nil, creds: []byte("MYCE_TOKEN=test\n"), config: raw} {
		if err := os.WriteFile(path, data, 0600); err != nil {
			t.Fatal(err)
		}
	}
	if code := run([]string{"__check-start", "queue", "--config", config}, nil, &bytes.Buffer{}, &bytes.Buffer{}); code != startupRefused {
		t.Fatalf("invalid joining address was not refused: exit %d", code)
	}
}

func TestStartupCheckTimeoutCanBeRetried(t *testing.T) {
	ctx, cancel := context.WithDeadline(t.Context(), time.Now().Add(-time.Second))
	defer cancel()
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	err = checkStart("queue", nil)(ctx, exe)
	if !errors.Is(err, context.DeadlineExceeded) || errors.Is(err, worker.ErrReleaseRefused) {
		t.Fatalf("startup timeout was not retryable: %v", err)
	}
}

func TestQueueListenerWaitsForItsAddress(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		attempts := 0
		bind := func(network, address string) (net.Listener, error) {
			attempts++
			switch {
			case attempts < 4:
				return nil, &net.OpError{Op: "listen", Net: network, Err: syscall.EADDRNOTAVAIL}
			case attempts < 8:
				return nil, &net.OpError{Op: "listen", Net: network, Err: syscall.EADDRINUSE}
			}
			return nil, syscall.EACCES
		}
		if _, err := listenQueue(t.Context(), "192.0.2.1:1", bind); !errors.Is(err, syscall.EACCES) || attempts != 8 {
			t.Fatalf("bind after delayed address assignment: %d attempts, %v", attempts, err)
		}
		ctx, stop := context.WithCancel(t.Context())
		attempts = 0
		stop()
		if _, err := listenQueue(ctx, "192.0.2.1:1", bind); !errors.Is(err, context.Canceled) || attempts != 1 {
			t.Fatalf("shutdown during bind: %d attempts, %v", attempts, err)
		}
	})
}

func TestQueueCheckFileStoreUsesStartupValidation(t *testing.T) {
	for _, tc := range []struct {
		name, contents, problem string
	}{
		{name: "valid", contents: `{"nas_copy_bytes_per_second": 1000000}`},
		{name: "negative", contents: `{"nas_copy_bytes_per_second": -1}`, problem: "must be nonnegative"},
		{name: "non-numeric", contents: `{"nas_copy_bytes_per_second": "slow"}`, problem: "nas_copy_bytes_per_second"},
		{name: "out of range", contents: `{"nas_copy_bytes_per_second": 9223372036854775808}`, problem: "nas_copy_bytes_per_second"},
		{name: "missing", problem: "candidate.json"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db := filepath.Join(t.TempDir(), "unopened", "queue.db")
			candidate := filepath.Join(t.TempDir(), "candidate.json")
			if tc.contents != "" {
				if err := os.WriteFile(candidate, []byte(tc.contents), 0o600); err != nil {
					t.Fatal(err)
				}
			}
			var out, errOut bytes.Buffer
			code := run([]string{"queue", "check-file-store", "--db", db, "--candidate", candidate}, strings.NewReader(""), &out, &errOut)
			if tc.problem == "" {
				if code != 0 || !strings.Contains(out.String(), "configuration verified") {
					t.Fatalf("preflight exit %d, stdout %q, stderr %q", code, &out, &errOut)
				}
			} else if code == 0 || out.Len() != 0 || !strings.Contains(errOut.String(), tc.problem) {
				t.Fatalf("preflight exit %d, stdout %q, stderr %q; want error containing %q", code, &out, &errOut, tc.problem)
			}
			if _, err := os.Stat(filepath.Dir(db)); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("preflight touched the destination database directory: %v", err)
			}
		})
	}
}

func TestQueueCheckStorageExcludesHostsBeforeProbing(t *testing.T) {
	for _, candidate := range []string{
		`{"Worker":{"role":"interactive"},"Roots":[{"Role":"store"}]}`,
		`{"Worker":{"role":"node"},"InteractiveReserveGB":12,"Roots":[{"Role":"offer"}]}`,
		`{"Worker":{"role":"services","storage_role":"no-retained-data"},"Roots":[{"Role":"share"}]}`,
	} {
		var out, errOut bytes.Buffer
		code := run([]string{"queue", "check-storage", "--inventory"}, strings.NewReader(`{"Candidate":`+candidate+`}`), &out, &errOut)
		if code == 0 || out.Len() != 0 || !strings.Contains(errOut.String(), "no retained data") {
			t.Fatalf("exit %d: %q %q", code, out.String(), errOut.String())
		}
	}
}

func TestQueueUpgradeDryRun(t *testing.T) {
	dir := t.TempDir()
	var out bytes.Buffer
	if code := run([]string{"queue", "upgrade", "--dry-run", dir}, nil, &out, &out); code == 0 {
		t.Fatal("accepted missing backup")
	}
	files, err := os.ReadDir(dir)
	if err != nil || len(files) != 0 {
		t.Fatalf("rehearsal wrote to source: %v %v", files, err)
	}
}

func TestLookingAtAQueueThatIsOff(t *testing.T) {
	db, to := filepath.Join(t.TempDir(), "queue.db"), filepath.Join(t.TempDir(), "copy.db")
	d, err := store.Open(db, contract.SystemClock{})
	if err == nil {
		_, err = d.Write(func(tx *store.Tx) error {
			return errors.Join(tx.Put(store.Settings, "a", 1), tx.Put(store.Settings, "b", nil))
		})
		err = errors.Join(err, d.Close())
	}
	if err != nil {
		t.Fatal(err)
	}
	const query = "SELECT id, data, NULL FROM settings WHERE id IN ('a','b') ORDER BY id"
	for _, tc := range []struct {
		args []string
		code int
		out  string
	}{
		{[]string{"read", "--db", db, query}, 0, "a|1|\nb|null|\n"},
		{[]string{"copy", "--db", db, to}, 0, ""},
		{[]string{"copy", "--db", db, to}, 1, ""}, // it is there now
		{[]string{"read", "--db", to, query}, 0, "a|1|\nb|null|\n"},
		{[]string{"read", "--db", db, "DELETE FROM settings"}, 1, ""},
		{[]string{"read", "--db", db + "x", query}, 1, ""},
		{[]string{"read", "--db", db}, 1, ""},
	} {
		var out, errOut bytes.Buffer
		if code := run(append([]string{"queue"}, tc.args...), nil, &out, &errOut); code != tc.code || out.String() != tc.out {
			t.Errorf("%v: exit %d, %q, %q", tc.args, code, &out, &errOut)
		}
	}
	if info, err := os.Stat(to); err != nil || info.Mode().Perm() != 0o600 && runtime.GOOS != "windows" {
		t.Errorf("the copy: %v, %v", info, err)
	}
}

func TestQueueRoleReportsCloseFailure(t *testing.T) {
	var diagnostics bytes.Buffer
	closeQueueRole(func() error { return errors.New("standby close failed") }, &diagnostics)
	if !strings.Contains(diagnostics.String(), "standby close failed") {
		t.Fatalf("missing shutdown diagnostic: %q", &diagnostics)
	}
	diagnostics.Reset()
	closeQueueRole(func() error { return nil }, &diagnostics)
	if diagnostics.Len() != 0 {
		t.Fatalf("normal shutdown logged a failure: %q", &diagnostics)
	}
}
