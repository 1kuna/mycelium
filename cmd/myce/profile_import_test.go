package main

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"mycelium/internal/authoring"
	"mycelium/internal/myce"
)

func TestProfileImportInterruptedAndRecovered(t *testing.T) {
	root := t.TempDir()
	if err := os.Mkdir(filepath.Join(root, "source"), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "source", "run.sh"), []byte("true\n"), 0600); err != nil {
		t.Fatal(err)
	}
	const size, prefix = 9 << 20, 1 << 20
	file, err := os.Create(filepath.Join(root, "dataset"))
	if err != nil {
		t.Fatal(err)
	}
	truncateErr := file.Truncate(size)
	if err := file.Close(); err != nil || truncateErr != nil {
		t.Fatalf("prepare sparse input: truncate=%v close=%v", truncateErr, err)
	}
	profile := `name: import
project: test
class: experiment
source: {directory: source}
run: {command: ["true"]}
needs: {cpu_cores: 1, memory_gb: 0.125}
targets: [{os: ` + runtime.GOOS + `, arch: ` + runtime.GOARCH + `, platform: cpu}]
check: ["true"]
shared_inputs: {data: {local: dataset}}
`
	profileDir := filepath.Join(root, ".mycelium", "profiles")
	if err := os.MkdirAll(profileDir, 0700); err != nil {
		t.Fatal(err)
	}
	profilePath := filepath.Join(profileDir, "import.yaml")
	if err := os.WriteFile(profilePath, []byte(profile), 0600); err != nil {
		t.Fatal(err)
	}
	state := t.TempDir()
	const token = "fixture-token"
	dev, err := myce.StartDev(myce.DevConfig{
		Address: "127.0.0.1:0", Database: filepath.Join(state, "queue.db"),
		Checkpoints: filepath.Join(state, "checkpoints"), FileStore: filepath.Join(state, "files"),
		Token: token, GPU: "cpu", Workers: 1, Interval: 10 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := dev.Close(); err != nil {
			t.Error(err)
		}
	})
	target, err := url.Parse(dev.URL)
	if err != nil {
		t.Fatal(err)
	}
	ref, err := myce.IdentifyFile(filepath.Join(root, "dataset"))
	if err != nil {
		t.Fatal(err)
	}
	endpoint := "/api/files/uploads/" + ref.SHA256
	receiptPath := filepath.Join(root, ".mycelium", "receipts", authoring.Digest([]string{"test", "import"}), "receipt.json")
	var submitted, committed atomic.Int32
	var prefixStored, resumed atomic.Bool

	// Limit the first PATCH before it reaches the real dev file store. Lose
	// its reply, then verify that same-key recovery starts at the saved offset.
	run := func(interrupt string, wantExit int) (profileReceipt, string) {
		t.Helper()
		ctx, cancel := context.WithTimeout(t.Context(), devTestTimeout)
		defer cancel()
		proxy := httputil.NewSingleHostReverseProxy(target)
		proxy.ErrorHandler = func(http.ResponseWriter, *http.Request, error) {
			panic(http.ErrAbortHandler)
		}
		proxy.ModifyResponse = func(res *http.Response) error {
			switch {
			case interrupt == "preflight" && res.Request.URL.Path == "/api/files/preflight":
				cancel()
				return context.Canceled
			case interrupt == "upload" && res.Request.Method == "PATCH" && res.Request.URL.Path == endpoint:
				prefixStored.Store(res.StatusCode == 204 && res.Header.Get("Upload-Offset") == "1048576")
				cancel()
				return context.Canceled
			case res.Request.Method == "POST" && res.Request.URL.Path == "/api/jobs":
				if res.StatusCode >= 200 && res.StatusCode < 300 {
					committed.Add(1)
				}
				if interrupt == "submit" {
					cancel()
					return context.Canceled
				}
			}
			return nil
		}
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == "PATCH" && r.URL.Path == endpoint {
				if interrupt == "upload" {
					r.Body = struct {
						io.Reader
						io.Closer
					}{io.LimitReader(r.Body, prefix), r.Body}
					r.ContentLength = prefix
				} else if r.Header.Get("Upload-Offset") == "1048576" {
					resumed.Store(true)
				}
			}
			if r.Method == "POST" && r.URL.Path == "/api/jobs" {
				submitted.Add(1)
			}
			proxy.ServeHTTP(w, r)
		}))
		defer server.Close()
		var out, stderr bytes.Buffer
		args := []string{"--profile", profilePath, "--key", "import", "--queue", server.URL, "--token", token, "--joining-file=", "--notify="}
		if interrupt == "" || interrupt == "preflight" {
			args = append(args, "--wait")
		}
		err := runCommand(ctx, args, &out, &stderr)
		if got := exitCode(err); got != wantExit {
			t.Fatalf("%s: exit=%d want %d, err=%v, stdout=%s, stderr=%s", interrupt, got, wantExit, err, &out, &stderr)
		}
		var receipt, retained profileReceipt
		if err := readProfileJSON(receiptPath, &retained); err != nil {
			t.Fatal(err)
		}
		if interrupt == "" {
			return retained, ""
		}
		receiptJSON := out.Bytes()
		if interrupt == "preflight" {
			receiptJSON = stderr.Bytes()
		}
		if err := json.Unmarshal(receiptJSON, &receipt); err != nil {
			t.Fatal(err)
		}
		if receipt.Key != "import" || retained.Key != receipt.Key ||
			!reflect.DeepEqual(receipt.ImportFailure, retained.ImportFailure) ||
			receipt.SubmitUnconfirmed != retained.SubmitUnconfirmed || receipt.JobID != retained.JobID {
			t.Fatalf("incorrect saved receipt\nstdout=%+v\nsaved=%+v", receipt, retained)
		}
		for _, bad := range []string{server.URL, root, token} {
			if strings.Contains(err.Error(), bad) {
				t.Fatalf("unsafe diagnostic: %v", err)
			}
		}
		return receipt, err.Error()
	}

	receipt, diagnostic := run("upload", 69)
	failure := receipt.ImportFailure
	if !prefixStored.Load() || submitted.Load() != 0 || receipt.JobID != "" ||
		receipt.Status != "intent" || receipt.Observation != "not_armed" || receipt.SubmitUnconfirmed != "" ||
		failure == nil || failure.Code != "input_import_failed" || failure.Phase != "upload" ||
		failure.Input != "shared/data" || failure.Cause != "cancelled" || failure.ElapsedSeconds <= 0 ||
		failure.Transfer == nil || failure.Transfer.SizeBytes != size ||
		failure.Transfer.ReadThrough < prefix || failure.Transfer.ReadThrough > size ||
		failure.Transfer.ConfirmedOffset == nil || *failure.Transfer.ConfirmedOffset != 0 {
		t.Fatalf("wrong interrupted import: prefixStored=%v submits=%d failure=%+v diagnostic=%s", prefixStored.Load(), submitted.Load(), failure, diagnostic)
	}
	for _, part := range []string{"input_import_failed", "operation=upload", "cancelled", "queue_confirmed_offset=0", "shared_inputs.NAME.nas", "sha256", "size_bytes"} {
		if !strings.Contains(diagnostic, part) || !strings.Contains(failure.NextStep, "shared_inputs.NAME.nas") {
			t.Fatalf("missing %q in recovery guidance: %s", part, diagnostic)
		}
	}
	receipt, diagnostic = run("submit", 69)
	if !resumed.Load() || committed.Load() != 1 || receipt.JobID != "" || receipt.ImportFailure != nil ||
		receipt.SubmitUnconfirmed != "cancelled" || !strings.Contains(diagnostic, "submission unconfirmed; retry the saved key") {
		t.Fatalf("wrong lost submission reply: resumed=%v commits=%d receipt=%+v diagnostic=%s", resumed.Load(), committed.Load(), receipt, diagnostic)
	}
	receipt, diagnostic = run("preflight", 69)
	if submitted.Load() != 1 || receipt.ImportFailure == nil || receipt.ImportFailure.Phase != "preflight" ||
		receipt.SubmitUnconfirmed != "cancelled" || !strings.Contains(diagnostic, "an earlier submission is still unconfirmed") {
		t.Fatalf("foreground preflight lost earlier submission evidence: receipt=%+v diagnostic=%s", receipt, diagnostic)
	}
	receipt, _ = run("", 0)
	if receipt.JobID == "" || !receipt.SubmissionReused || receipt.SubmitUnconfirmed != "" || receipt.ImportFailure != nil {
		t.Fatalf("saved key did not recover the original job: %+v", receipt)
	}
}
