package core

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"reflect"
	"strings"
	"testing"

	"mycelium/v7/api"
	"mycelium/v7/contract"
	environment "mycelium/v7/env"
	"mycelium/v7/internal/command"
)

// Keep reads explicit too. A new authority method must make a deliberate
// choice even if the old term-bound leader implements it immediately.
func TestCommandAuthority(t *testing.T) {
	writes := map[string]command.Op{
		"Submit": command.Submit, "Cancel": command.Cancel, "CancelKey": command.CancelKey,
		"Pause": command.Pause, "Resume": command.Resume, "AddExtension": command.AddExtension,
		"SetReceiver": command.SetReceiver, "Leave": command.Leave, "SetHostOff": command.SetHostOff,
		"SetPolicy": command.SetPolicy, "SetParity": command.SetParity, "SetSetting": command.SetSetting,
		"Checkin": command.Checkin, "Complete": command.Complete, "PublishCheckpoint": command.PublishCheckpoint,
		"AppendLogs": command.AppendLogs, "Sleep": command.Sleep, "Tick": command.Tick,
		"FileStored": command.FileStored, "FileReused": command.FileReused, "RecordStoreRefusal": command.RecordStoreRefusal,
		"CondemnFiles": command.CondemnFiles, "FinishFileSweep": command.FinishFileSweep,
		"RecordCompletionDelivery": command.RecordCompletionDelivery, "RecordSubmissionDelivery": command.RecordSubmissionDelivery,
	}
	authority := reflect.TypeFor[queueAuthority]()
	for i := range authority.NumMethod() {
		name := authority.Method(i).Name
		switch name {
		case "Job", "Wait", "Logs", "Ledger", "View", "CapacityHistory", "Extension", "Extensions",
			"Receiver", "CompletionHeads", "FailedCompletions", "SubmissionHeads", "FailedSubmissions",
			"HostState", "Policy", "Parity", "Setting", "EventSequence", "Events", "IndexedFile", "OldestFiles":
			continue
		}
		op, ok := writes[name]
		if !ok {
			t.Fatalf("missing command for %s", name)
		}
		delete(writes, name)
		_, requestErr := command.Capture(io.Discard, command.Request{Op: op})
		_, eventErr := (command.Event{Op: op}).Input()
		if (requestErr == nil) == (eventErr == nil) {
			t.Fatalf("ambiguous or unsupported command for %s", name)
		}
	}
	if len(writes) != 0 {
		t.Fatalf("unknown authority mutations: %v", writes)
	}
}

func TestCommandRetryDigest(t *testing.T) {
	var original [32]byte
	var wire [32]byte
	for index, raw := range []string{
		`{"machine":"a","round":1}`,
		`{"retry":true,"round":1,"machine":"\u0061","future":1}`,
		`{"machine":"a","round":2}`,
	} {
		var spool bytes.Buffer
		in, err := command.Capture(&spool, command.Request{Op: command.Checkin, Body: strings.NewReader(raw), Length: int64(len(raw))})
		if err != nil {
			t.Fatal(err)
		}
		var report contract.Checkin
		if err := json.Unmarshal(spool.Bytes(), &report); err != nil {
			t.Fatal(err)
		}
		report.Retry = false
		op, _, err := ownRequest(t.Context(), "checkin", report)
		if err != nil {
			t.Fatal(err)
		}
		other, _, err := ownRequest(t.Context(), "complete", report)
		if err != nil || op.Digest == other.Digest {
			t.Fatal("method missing from digest")
		}
		if index == 0 {
			original, wire = op.Digest, in.Digest
		}
		var record bytes.Buffer
		facts := command.Facts{Executor: 1, Canonicalizer: 1, Semantic: op.Digest}
		if err := in.Encode(&record, &spool, facts); err != nil {
			t.Fatal(err)
		}
		got, binding, err := command.Decode(io.Discard, &record)
		if err != nil || binding != facts || (binding.Semantic == original) != (index < 2) || (got.Digest == wire) != (index == 0) {
			t.Fatalf("retry digest for delivery %d: %v", index, err)
		}
	}
}

// This constructor is test-only. Stage before the existing HTTP decoder,
// then let the standalone validator and SQLite writer expand the recipes.
// The encoded command must still contain only the originating HTTP bytes.
func TestCommandRegistrationHTTP(t *testing.T) {
	e := newEnv(t)
	e.q.cfg.Register = environment.Register
	handler := api.Handler(e.q, e.blobs, api.Options{Token: "test"})
	lock := bytes.Repeat([]byte(" "), 1<<20)
	copy(lock, "version = 1\n")
	doc := `name: demo
version: "1"
purpose: Exercise a bundled lock
variants:
  - target: {os: linux, arch: amd64, platform: cpu}
    environments: &env {run: {lock_file: uv.lock, python: "3.12"}}
    execution: &run {main: {command: [python], environment: run}}
  - target: {os: linux, arch: arm64, platform: cpu}
    environments: *env
    execution: *run
  - target: {os: darwin, arch: arm64, platform: cpu}
    environments: *env
    execution: *run
  - target: {os: windows, arch: amd64, platform: cpu}
    environments: *env
    execution: *run
`
	ext := contract.Extension{Files: map[string][]byte{
		"extension.yaml": []byte(doc), "uv.lock": lock, "pyproject.toml": []byte("[project]\nname = 'demo'\n"),
	}}
	raw, err := json.Marshal(ext)
	if err != nil {
		t.Fatal(err)
	}
	semantic, _, err := ownRequest(t.Context(), "add-extension", ext)
	if err != nil {
		t.Fatal(err)
	}
	pad := strings.Repeat(" ", 64<<10)
	parts := []io.Reader{bytes.NewReader(raw)}
	for left := command.MaxBody - len(raw); left > 0; left -= len(pad) {
		parts = append(parts, strings.NewReader(pad[:min(left, len(pad))]))
	}
	req := httptest.NewRequest(http.MethodPost, "/api/extensions", io.MultiReader(parts...))
	req.Header.Set("Authorization", "Bearer test")
	spool, err := os.CreateTemp(t.TempDir(), "original")
	if err != nil {
		t.Fatal(err)
	}
	defer spool.Close()
	in, err := command.CaptureHTTP(spool, contract.RouteExtensionAdd, req, 0, "")
	if err != nil || in.Lengths[command.Body] != command.MaxBody {
		t.Fatalf("capture: %v", err)
	}
	body, err := in.Field(spool, command.Body)
	if err != nil {
		t.Fatal(err)
	}
	req.Body = io.NopCloser(body)
	w := httptest.NewRecorder()
	handler.ServeHTTP(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("registration: %d %s", w.Code, w.Body)
	}
	registered, err := environment.Register(ext)
	if err != nil {
		t.Fatal(err)
	}
	got, err := e.q.Extension(t.Context(), registered.Digest)
	if err != nil || len(got.Variants) != 4 {
		t.Fatalf("missing targets: %v", err)
	}
	for _, v := range got.Variants {
		if !bytes.Equal(v.Environments["run"].Files["uv.lock"], lock) {
			t.Fatalf("lost lock for %v", v.Target)
		}
	}
	record, err := os.CreateTemp(t.TempDir(), "encoded")
	if err != nil {
		t.Fatal(err)
	}
	defer record.Close()
	facts := command.Facts{Executor: 1, Canonicalizer: 1, Semantic: semantic.Digest}
	if _, err := spool.Seek(0, io.SeekStart); err != nil {
		t.Fatal(err)
	}
	if err := in.Encode(record, spool, facts); err != nil {
		t.Fatal(err)
	}
	n, err := record.Seek(0, io.SeekCurrent)
	if err != nil || n+128 > command.MaxBody+1024+17*128 {
		t.Fatalf("amplified registration: %d %v", n, err)
	}
	h := sha256.New()
	restored, f, err := command.Decode(h, io.NewSectionReader(record, 0, n))
	if err != nil || f != facts || restored != in || [32]byte(h.Sum(nil)) != in.Digest {
		t.Fatalf("recovery: %v", err)
	}
}
