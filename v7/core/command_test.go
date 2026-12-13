package core

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"runtime"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"mycelium/v7/api"
	"mycelium/v7/author"
	"mycelium/v7/contract"
	environment "mycelium/v7/env"
	"mycelium/v7/internal/command"
	"mycelium/v7/internal/memberfs"
	"mycelium/v7/internal/paged"
	"mycelium/v7/store"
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
	// Drive the same captured request through the versioned executor.
	replica := testExecutor(t, t.TempDir(), false)
	commandBase(t, replica)
	run, _, err := replica.begin(t.Context(), in, io.NewSectionReader(spool, 0, command.MaxBody), testChoices(replica), false)
	if err != nil {
		t.Fatal(err)
	}
	result := finishCommand(t, run)
	if result.Semantic != semantic.Digest {
		t.Fatal("registration changed retry identity")
	}
	if err := run.publish(t.Context(), in, result); err != nil {
		t.Fatal(err)
	}
	err = replica.data.Read(t.Context(), func(v *paged.View) error {
		var row store.RegisteredExtension
		found, err := pagedRow(v, store.Extensions, got.Digest, &row)
		if err != nil || !found || row.RegistrationOrder != result.Sequence+1 {
			t.Fatalf("registration: %t %v", found, err)
		}
		for _, variant := range row.Variants {
			if len(variant.Environments["run"].Files) != 0 {
				t.Fatal("duplicated the bundled lock")
			}
		}
		restored, err := environment.Register(row.Extension)
		if err != nil || !reflect.DeepEqual(restored, got) {
			t.Fatalf("reopened extension differs from standalone: %v", err)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}

	t.Run("migrated bundled lock", func(t *testing.T) {
		ctx := t.Context()
		// The standalone row includes four expanded recipes and is larger
		// than an executor step even for the next tiny registration.
		migrated, _, _ := migrateCommands(t, e)
		var legacy bytes.Buffer
		if err := migrated.data.Read(ctx, func(v *paged.View) error {
			_, err := store.PagedGet(v, store.Extensions, got.Digest, &legacy)
			return err
		}); err != nil || legacy.Len() <= 64*paged.PageSize {
			t.Fatalf("legacy row: %d bytes, %v", legacy.Len(), err)
		}
		tiny := contract.Extension{Files: map[string][]byte{"extension.yaml": []byte("name: tiny\nversion: '1'\npurpose: test\nplatforms: [cpu]\nrun: [tiny]\n")}}
		input, wire := captureAdmin(t, command.Request{Op: command.AddExtension}, tiny)
		t.Logf("migrated %d bytes before %d-byte registration", legacy.Len(), len(wire))
		register := func(input command.Input, src io.Reader) {
			t.Helper()
			x, _, err := migrated.begin(ctx, input, src, testChoices(migrated), false)
			if err != nil {
				t.Fatal(err)
			}
			if err := x.publish(ctx, input, finishCommand(t, x)); err != nil {
				t.Fatal(err)
			}
		}
		register(input, bytes.NewReader(wire))
		register(in, io.NewSectionReader(spool, 0, command.MaxBody))
		want, err := environment.Register(tiny)
		if err != nil {
			t.Fatal(err)
		}
		if err := migrated.data.Read(ctx, func(v *paged.View) error {
			var row store.RegisteredExtension
			ok, err := pagedRow(v, store.Extensions, want.Digest, &row)
			if err != nil || !ok || row.Name != want.Name {
				t.Fatalf("missing new registration: %v", err)
			}
			var after bytes.Buffer
			if _, err := store.PagedGet(v, store.Extensions, got.Digest, &after); err != nil || !bytes.Equal(legacy.Bytes(), after.Bytes()) {
				t.Fatalf("duplicate rewrote original registration: %v", err)
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}

		// The same name and version with different contents must still conflict.
		tiny.Files["extension.yaml"] = bytes.ReplaceAll(tiny.Files["extension.yaml"], []byte("tiny"), []byte("demo"))
		input, wire = captureAdmin(t, command.Request{Op: command.AddExtension}, tiny)
		x, _, err := migrated.begin(ctx, input, bytes.NewReader(wire), testChoices(migrated), false)
		if err != nil {
			t.Fatal(err)
		}
		for {
			_, done, err := x.step(ctx)
			if err != nil || done {
				if !errors.Is(err, command.ErrConflict) || migrated.data.Current() != x.binding.Base {
					t.Fatalf("version conflict: %v", err)
				}
				break
			}
		}
	})
}

// The only constructor for the command path. Upgraded members have a
// different default program. Replaying the retained log must never use it.
func testExecutor(t *testing.T, dir string, upgrade bool) *executor {
	t.Helper()
	limits := paged.Limits{DiskBytes: 512 << 20, SnapshotBytes: 128 << 20, PinnedBytes: 256 << 20, Lifetime: time.Minute}
	s, err := paged.Open(dir, [16]byte{1}, limits)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := s.Close(); err != nil {
			t.Error(err)
		}
	})
	v1 := program{decode: decodeAdminV1, apply: (*adminCommand).apply}
	e := &executor{data: s, versions: map[uint16]program{1: v1}}
	if upgrade {
		e.versions[2] = program{decode: func(context.Context, command.Input, []byte, io.Reader) (*adminCommand, error) {
			t.Fatal("used new defaults on an old command")
			return nil, command.ErrFormat
		}, apply: func(*adminCommand, *paged.View, *store.PagedTx, *paged.Cursor, command.Facts) (bool, error) {
			t.Fatal("used new executor on an old command")
			return false, command.ErrFormat
		}}
	}
	return e
}

func commandBase(t *testing.T, e *executor) {
	t.Helper()
	err := e.data.Update(t.Context(), e.data.Current(), paged.Position{Index: 3, Term: 1, Sequence: 1}, func(b *paged.Batch) error {
		if err := putJSON(b, paged.Key{Space: paged.Fence, Owner: 1}, command.Epoch{Number: 1, RetryThrough: 1 << 60}); err != nil {
			return err
		}
		_, err := store.EditPaged(b, 1, 1, &paged.Cursor{}, func(tx *store.PagedTx) (bool, error) {
			d := contract.SubmissionDelivery{Payload: contract.SubmissionWebhook{ID: "submission", Project: "sample", Class: "test", SubmittedAt: time.Unix(0, 1).UTC()}, ReceiverName: "on-submit"}
			if err := writeRow(tx, store.SubmissionDeliveries, d.Payload.ID, d); err != nil {
				return false, err
			}
			return true, writeRow(tx, store.CompletionDeliveries, "job", contract.WebhookOutcome{}, "sample/done", "1970-01-01T00:00:01")
		})
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
}

func testChoices(e *executor) command.Facts {
	base := e.data.Current()
	return command.Facts{Executor: 1, Canonicalizer: 1, BaseRoot: base.Digest, BaseIndex: base.Index, BaseTerm: base.Term, Sequence: base.Sequence, Index: base.Index + 1, Term: 2, OpenedAt: 10, Clock: 2e9 + int64(base.Sequence), Seed: sha256.Sum256([]byte(fmt.Sprint(base.Sequence))), Verdict: 1}
}

func captureAdmin(t *testing.T, req command.Request, body any) (command.Input, []byte) {
	t.Helper()
	if body != nil {
		raw, err := json.Marshal(body)
		if err != nil {
			t.Fatal(err)
		}
		req.Body, req.Length = bytes.NewReader(raw), int64(len(raw))
	}
	var spool bytes.Buffer
	in, err := command.Capture(&spool, req)
	if err != nil {
		t.Fatal(err)
	}
	return in, spool.Bytes()
}

func finishCommand(t *testing.T, x *execution) command.Facts {
	t.Helper()
	for {
		f, done, err := x.step(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		if x.owner.data.Current() != x.binding.Base {
			t.Fatal("private step became visible")
		}
		if done {
			return f
		}
	}
}

func TestCommandExecutorRefusal(t *testing.T) {
	ctx := t.Context()
	dir := t.TempDir()
	e := testExecutor(t, dir, false)
	commandBase(t, e)
	base := e.data.Current()
	req := command.Request{Op: command.SetSetting, First: "option", Epoch: 1, RetryID: "test"}
	in, raw := captureAdmin(t, req, true)
	f := testChoices(e)
	x, _, err := e.begin(ctx, in, bytes.NewReader(raw), f, false)
	if err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if _, done, err := x.step(ctx); err != nil || done {
			t.Fatalf("early completion %t %v", done, err)
		}
	}
	if err := e.data.Close(); err != nil {
		t.Fatal(err)
	}
	e = testExecutor(t, dir, true)
	if err := e.data.Collect(ctx); err != nil {
		t.Fatal(err)
	}
	x, _, err = e.begin(ctx, in, bytes.NewReader(raw), f, false)
	if err != nil {
		t.Fatal(err)
	}
	good := finishCommand(t, x)
	if err := e.data.Close(); err != nil {
		t.Fatal(err)
	}
	e = testExecutor(t, dir, true)
	for _, corrupt := range []func(*command.Facts){
		func(f *command.Facts) { f.Verdict = 0 },
		func(f *command.Facts) { f.Effects[0] ^= 1 },
		func(f *command.Facts) { f.ResultRoot[0] ^= 1 },
		func(f *command.Facts) { f.Steps-- },
		func(f *command.Facts) { f.Semantic[0] ^= 1 },
		func(f *command.Facts) { f.BaseRoot[0] ^= 1 },
	} {
		bad := good
		corrupt(&bad)
		candidate, _, err := e.begin(ctx, in, bytes.NewReader(raw), bad, true)
		if err == nil {
			_, _, err = candidate.step(ctx)
		}
		if err == nil || e.data.Current() != base {
			t.Fatalf("corrupted decision accepted: %+v", bad)
		}
	}
	replay, _, err := e.begin(ctx, in, bytes.NewReader(raw), good, true)
	if err != nil {
		t.Fatal(err)
	}
	if got := finishCommand(t, replay); got != good {
		t.Fatal("seal changed on reopen")
	}
	delete(e.versions, 1)
	if _, _, err := e.begin(ctx, in, bytes.NewReader(raw), good, true); !errors.Is(err, command.ErrFormat) {
		t.Fatalf("missing executor %v", err)
	}
	if err := replay.publish(ctx, in, good); err == nil || e.data.Current() != base {
		t.Fatal("published without historical executor")
	}
	e.versions[1] = program{decodeAdminV1, (*adminCommand).apply}
	wrong := good
	wrong.Effects[0] ^= 1
	if err := replay.publish(ctx, in, wrong); err == nil || e.data.Current() != base {
		t.Fatal("published mismatched ordered result")
	}
	substituted := in
	substituted.Digest[0] ^= 1
	if err := replay.publish(ctx, substituted, good); err == nil || e.data.Current() != base {
		t.Fatal("accepted different wire input")
	}
	if err := replay.publish(ctx, in, good); err != nil {
		t.Fatal(err)
	}
	visible := e.data.Current()
	if visible.Sequence != base.Sequence+1 {
		t.Fatal("wrong applied sequence")
	}
	if _, saved, err := e.begin(ctx, in, bytes.NewReader(raw), testChoices(e), false); err != nil || saved == nil || saved.Sequence != visible.Sequence || e.data.Current() != visible {
		t.Fatalf("duplicate: %+v %v", saved, err)
	}
	conflict, other := captureAdmin(t, req, false)
	if _, _, err := e.begin(ctx, conflict, bytes.NewReader(other), testChoices(e), false); !errors.Is(err, command.ErrConflict) {
		t.Fatalf("changed retry: %v", err)
	}
	next, body := captureAdmin(t, command.Request{Op: command.SetSetting, First: "next"}, true)
	f = testChoices(e)
	f.OpenedAt++
	x, _, err = e.begin(ctx, next, bytes.NewReader(body), f, false)
	if err != nil {
		t.Fatal(err)
	}
	for err == nil {
		_, done, stepErr := x.step(ctx)
		if done {
			t.Fatal("term readiness changed")
		}
		err = stepErr
	}
	if !errors.Is(err, paged.ErrBase) || e.data.Current() != visible {
		t.Fatalf("readiness mismatch: %v", err)
	}
}

func TestCommandExecutorReplay(t *testing.T) {
	if dir := os.Getenv("MYCE_EXECUTOR_FIXTURE"); dir != "" {
		// This process has a synthetic wall clock and different entropy.
		rand.Reader = bytes.NewReader(bytes.Repeat([]byte{0x91}, 4096))
		synctest.Test(t, func(t *testing.T) { runAdminHistory(t, dir, true) })
		return
	}
	dir := t.TempDir()
	runAdminHistory(t, dir, false)
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	child := exec.CommandContext(t.Context(), exe, "-test.run=^TestCommandExecutorReplay$", "-test.v")
	child.Env = append(os.Environ(), "MYCE_EXECUTOR_FIXTURE="+dir, "TZ=Pacific/Honolulu", "GOMAXPROCS=1", "GODEBUG=cpu.all=off,cryptocustomrand=1")
	out, err := child.CombinedOutput()
	if err != nil {
		t.Fatalf("replay %v: %s", err, out)
	}
	t.Logf("upgraded process: %s", out)
}

func runAdminHistory(t *testing.T, dir string, upgrade bool) {
	ctx := t.Context()
	dataDir := t.TempDir()
	e := testExecutor(t, dataDir, upgrade)
	commandBase(t, e)
	// Change both the query plan and object numbers independently of
	// logical contents. SQLite can satisfy the ordered scan from this
	// covering index without visiting the original table.
	if upgrade {
		if err := e.data.Close(); err != nil {
			t.Fatal(err)
		}
		db, err := sql.Open("sqlite", filepath.Join(dataDir, "projection.db"))
		if err != nil {
			t.Fatal(err)
		}
		_, err = db.Exec("CREATE INDEX alternate ON facts(gen,k,attr,object); INSERT INTO objects(id,size) VALUES(500,0); ANALYZE")
		if err != nil {
			t.Fatal(err)
		}
		var id, parent, unused int
		var detail string
		err = db.QueryRow("EXPLAIN QUERY PLAN SELECT k,attr,object FROM facts WHERE gen=? AND k>? ORDER BY k LIMIT 1", 2, []byte{}).Scan(&id, &parent, &unused, &detail)
		if err != nil || !strings.Contains(detail, "COVERING INDEX alternate") {
			t.Fatalf("alternate query plan %q: %v", detail, err)
		}
		if err := db.Close(); err != nil {
			t.Fatal(err)
		}
		e = testExecutor(t, dataDir, true)
	}
	h := sha256.New()
	var position int
	apply := func(in command.Input, raw []byte) {
		t.Helper()
		position++
		path := filepath.Join(dir, fmt.Sprint(position))
		f := testChoices(e)
		if upgrade {
			wire, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			var payload bytes.Buffer
			got, recorded, err := command.Decode(&payload, bytes.NewReader(wire))
			if err != nil || got != in || !bytes.Equal(payload.Bytes(), raw) {
				t.Fatalf("wire %d: %v", position, err)
			}
			f = recorded
		}
		x, _, err := e.begin(ctx, in, bytes.NewReader(raw), f, upgrade)
		if err != nil {
			t.Fatal(err)
		}
		got := finishCommand(t, x)
		if !upgrade {
			var wire bytes.Buffer
			if err := in.Encode(&wire, bytes.NewReader(raw), got); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(path, wire.Bytes(), 0600); err != nil {
				t.Fatal(err)
			}
		}
		if err := x.publish(ctx, in, got); err != nil {
			t.Fatal(err)
		}
		h.Write(got.Effects[:])
		h.Write(got.ResultRoot[:])
		if err := e.data.Read(ctx, func(v *paged.View) error {
			if _, err := store.PagedDigest(v); err != nil {
				return err
			}
			if err := v.Verify(); err != nil {
				return err
			}
			return v.Copy(x.key, h)
		}); err != nil {
			t.Fatal(err)
		}
	}
	request := func(req command.Request, body any) {
		t.Helper()
		req.Epoch, req.RetryID = 1, fmt.Sprint(position+1)
		apply(captureAdmin(t, req, body))
	}
	request(command.Request{Op: command.SetSetting, First: "a\x00b"}, map[string]string{"z": "<x>", "a": "first"})
	request(command.Request{Op: command.SetReceiver, First: "sample", Second: "on-submit"}, contract.Receiver{URL: "https://example.invalid", Event: contract.EventSubmitted})
	doc := "name: demo\nversion: '1'\npurpose: test\nplatforms: [cpu]\nrun: [demo]\nassets:\n  z: {sha256: '" + strings.Repeat("a", 64) + "'}\n  a: {sha256: '" + strings.Repeat("b", 64) + "'}\n"
	files := map[string][]byte{}
	names := []string{"extension.yaml", "run"}
	if upgrade {
		names[0], names[1] = names[1], names[0]
	}
	for _, name := range names {
		files[name] = []byte(doc)
	}
	request(command.Request{Op: command.AddExtension}, contract.Extension{Files: files})
	rev := uint64(0)
	request(command.Request{Op: command.SetPolicy}, contract.PolicyUpdate{ExpectedRevision: &rev, YAML: strings.Replace(DefaultPolicy, "projects: {}", "projects: {z: {weight: 1.25}, a: {weight: 2}}", 1)})
	p := contract.ParityApproval{Project: "sample", Work: "extension:demo", Kind: "cpu", Evidence: "fixture"}
	request(command.Request{Op: command.SetParity}, p)
	request(command.Request{Op: command.RemoveParity}, p)
	request(command.Request{Op: command.SetSetting, First: "a\x00b"}, nil)
	var delivery command.Event
	if err := e.data.Read(ctx, func(v *paged.View) error {
		var r contract.Receiver
		if ok, err := pagedRow(v, store.Receivers, "sample/on-submit", &r); err != nil || !ok || r.Registration == "" {
			t.Fatalf("registration: %+v %v", r, err)
		}
		var data bytes.Buffer
		if err := store.CopyColumn(v, store.SubmissionDeliveries, 1, "data", &data); err != nil {
			return err
		}
		delivery = command.Event{Op: command.RecordSubmissionDelivery, Ordinal: 1, Attempt: 1, Phase: 503, Digest: deliveryBinding("submission", data.String(), "sample/on-submit", "", r.Digest())}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	event := func(ev command.Event) {
		in, err := ev.Input()
		if err != nil {
			t.Fatal(err)
		}
		apply(in, nil)
	}
	event(delivery)
	event(delivery) // stale retry must not spend another attempt
	event(command.Event{Op: command.RecordCompletionDelivery, Ordinal: 1, Attempt: 1, Success: 1, Digest: deliveryBinding("job", "{}", "sample/done", "1970-01-01T00:00:01", "")})
	if err := e.data.Read(ctx, func(v *paged.View) error {
		var outcome contract.WebhookOutcome
		var d contract.SubmissionDelivery
		var policy store.PolicyDoc
		var change bytes.Buffer
		if ok, err := pagedRow(v, store.CompletionDeliveries, "job", &outcome); err != nil || !ok || !outcome.Delivered {
			t.Fatalf("completion: %+v %v", outcome, err)
		}
		if ok, err := pagedRow(v, store.SubmissionDeliveries, "submission", &d); err != nil || !ok || d.Outcome.Failures != 1 || d.Outcome.Error != "receiver_http_503" || d.Outcome.RetryAt == nil || d.Outcome.RetryAt.UnixNano() != 7e9+8 {
			t.Fatalf("retry: %+v %v", d, err)
		}
		if ok, err := pagedRow(v, store.Policies, "policy", &policy); err != nil || !ok || policy.Revision != 1 {
			t.Fatalf("policy: %+v %v", policy, err)
		}
		if ok, err := store.PagedGet(v, store.Settings, "a\x00b", io.Discard); err != nil || ok {
			t.Fatal("deleted setting survived")
		}
		if err := store.CopyColumn(v, "changes", 5, "id", &change); err != nil || change.String() != strings.Repeat("b", 64) {
			t.Fatalf("asset ordering %q %v", change.String(), err)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	sum := fmt.Sprintf("%x", h.Sum(nil))
	t.Logf("%s %s/%s, %d ordered commands, effects, roots and receipts %s", runtime.Version(), runtime.GOOS, runtime.GOARCH, position, sum)
	// One cross-platform vector, including exact receipt bytes after each switch.
	if sum != "2fe2e013e25090c2a4d03d4e3f976f2fa71614d4f0112b5afe536e1cdc5703a1" {
		t.Fatal("v1 history changed")
	}
}

func migrateCommands(t *testing.T, source *env) (*executor, *store.Journal, *store.DB) {
	t.Helper()
	ctx := t.Context()
	j, err := source.q.db.StartJournal()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { j.Close() })
	dir := t.TempDir()
	paths := memberfs.Paths{Queue: filepath.Join(dir, "queue.db"), Log: filepath.Join(dir, "log.db")}
	if _, err := j.BackupSeed(ctx, paths); err != nil {
		t.Fatal(err)
	}
	seed, err := store.OpenSeed(paths.Queue)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { seed.Close() })
	replica := testExecutor(t, t.TempDir(), false)
	if err := seed.ConvertSeed(ctx, replica.data); err != nil {
		t.Fatal(err)
	}
	return replica, j, seed
}

func TestCommandStandaloneHistory(t *testing.T) {
	ctx := t.Context()
	source := newEnv(t)
	source.q.cfg.Register = environment.Register
	replica, j, seed := migrateCommands(t, source)
	ref := testExecutor(t, t.TempDir(), false)
	digest := func(s *paged.Store) [32]byte {
		var sum [32]byte
		if err := s.Read(ctx, func(v *paged.View) error {
			var err error
			sum, err = store.PagedDigest(v)
			return err
		}); err != nil {
			t.Fatal(err)
		}
		return sum
	}
	// Compare all original typed columns and changes with the same
	// standalone transitions. Only the replica has extra executor facts.
	apply := func(req command.Request, body any, err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		in, raw := captureAdmin(t, req, body)
		f := testChoices(replica)
		f.Clock = source.clock.Now().UnixNano()
		x, _, err := replica.begin(ctx, in, bytes.NewReader(raw), f, false)
		if err != nil {
			t.Fatal(err)
		}
		got := finishCommand(t, x)
		if err := x.publish(ctx, in, got); err != nil {
			t.Fatal(err)
		}
		if err := j.CatchUp(ctx, seed, ref.data); err != nil {
			t.Fatal(err)
		}
		if digest(ref.data) != digest(replica.data) {
			t.Fatalf("standalone history differs at %d", in.Op)
		}
	}
	setting := command.Request{Op: command.SetSetting, First: "example"}
	apply(setting, true, source.q.SetSetting(ctx, setting.First, []byte("true")))
	rev := uint64(0)
	_, err := source.q.SetPolicy(ctx, []byte(DefaultPolicy), rev)
	apply(command.Request{Op: command.SetPolicy}, contract.PolicyUpdate{ExpectedRevision: &rev, YAML: DefaultPolicy}, err)
	ext := contract.Extension{Files: map[string][]byte{"extension.yaml": []byte("name: demo\nversion: '1'\npurpose: test\nplatforms: [cpu]\nrun: [demo]\n")}}
	_, err = source.q.AddExtension(ctx, ext)
	apply(command.Request{Op: command.AddExtension}, ext, err)
	apply(setting, nil, source.q.SetSetting(ctx, setting.First, nil))
}

func TestCommandMigratedMetadata(t *testing.T) {
	ctx := t.Context()
	source := newEnv(t)
	old := store.PolicyDoc{Revision: 42, YAML: "#" + strings.Repeat("x", 5<<20)}
	r := contract.Receiver{URL: "https://example.invalid/" + strings.Repeat("雪<&>", 1<<19), Registration: "original"}
	if err := source.q.write(func(tx *store.Tx) error {
		if err := tx.Put(store.Policies, "policy", old); err != nil {
			return err
		}
		if err := tx.Put(store.Receivers, "sample/hook", r); err != nil {
			return err
		}
		return tx.Put(store.CompletionDeliveries, "job", contract.WebhookOutcome{}, "sample/hook", "1970-01-01T00:00:01")
	}); err != nil {
		t.Fatal(err)
	}
	e, _, _ := migrateCommands(t, source)
	apply := func(in command.Input, wire []byte) {
		t.Helper()
		x, _, err := e.begin(ctx, in, bytes.NewReader(wire), testChoices(e), false)
		if err != nil {
			t.Fatal(err)
		}
		f := finishCommand(t, x)
		checkDecision(t, in, wire, f)
		if err := x.publish(ctx, in, f); err != nil {
			t.Fatal(err)
		}
	}
	apply(captureAdmin(t, command.Request{Op: command.SetPolicy}, contract.PolicyUpdate{YAML: DefaultPolicy, ExpectedRevision: &old.Revision}))
	ev := command.Event{Op: command.RecordCompletionDelivery, Ordinal: 1, Attempt: 1, Success: 1, Digest: deliveryBinding("job", "{}", "sample/hook", "1970-01-01T00:00:01", r.Digest())}
	in, err := ev.Input()
	if err != nil {
		t.Fatal(err)
	}
	apply(in, nil)
	if err := e.data.Read(ctx, func(v *paged.View) error {
		var policy store.PolicyDoc
		if ok, err := pagedRow(v, store.Policies, "policy", &policy); !ok || err != nil || policy.Revision != 43 {
			t.Fatalf("replace: %d %v", policy.Revision, err)
		}
		var delivery contract.WebhookOutcome
		if ok, err := pagedRow(v, store.CompletionDeliveries, "job", &delivery); !ok || err != nil || !delivery.Delivered {
			t.Fatalf("delivery: %+v %v", delivery, err)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

type decisionBytes uint64

func (n *decisionBytes) Write(p []byte) (int, error) { *n += decisionBytes(len(p)); return len(p), nil }

func checkDecision(t *testing.T, in command.Input, wire []byte, f command.Facts) {
	t.Helper()
	var n decisionBytes
	if err := in.Encode(&n, bytes.NewReader(wire), f); err != nil {
		t.Fatal(err)
	}
	r := uint64(len(wire))
	const chunk = 4 * command.Fragment
	d := uint64(n) + 128
	if d > r+1024+128*((r+chunk-1)/chunk) || d > command.MaxRecord {
		t.Fatalf("D=%d R=%d", d, r)
	}
	t.Logf("op=%d R=%d D=%d steps=%d", in.Op, r, d, f.Steps)
}

func jobCommand(t *testing.T, e *executor, req command.Request, body any) (decisionReceipt, command.Facts) {
	t.Helper()
	in, raw := captureAdmin(t, req, body)
	x, prior, err := e.begin(t.Context(), in, bytes.NewReader(raw), testChoices(e), false)
	if err != nil || prior != nil {
		t.Fatalf("begin: %v, prior=%v", err, prior)
	}
	f := finishCommand(t, x)
	checkDecision(t, in, raw, f)
	if err := x.publish(t.Context(), in, f); err != nil {
		t.Fatal(err)
	}
	return x.receipt, f
}

func checkPools(t *testing.T, e *executor) {
	t.Helper()
	stats := e.data.Stats()
	t.Logf("pool peak %v, pinned %d", stats.Peak, stats.PeakPinnedBytes)
	for i, peak := range stats.Peak {
		if peak > 32<<20 || stats.Current[i] != 0 || stats.Readers != 0 || stats.PinnedBytes != 0 {
			t.Fatalf("pool leak or overrun %+v", stats)
		}
	}
}

func TestCommandJobFanout(t *testing.T) {
	for _, large := range []bool{false, true} {
		t.Run(fmt.Sprintf("large=%t", large), func(t *testing.T) {
			ctx := t.Context()
			dir := t.TempDir()
			e := testExecutor(t, dir, false)
			commandBase(t, e)
			s := spec("split")
			s.SubmissionKey = "batch"
			s.FanOut = &contract.FanOut{}
			s.Files = contract.FileManifest{}
			padding := ""
			if large {
				padding = strings.Repeat("segment/", 1024)
			}
			for i := range 4096 {
				name := fmt.Sprintf("file/%04d", i)
				if i > 0 {
					name += padding
				}
				s.Files[name] = contract.FileRef{SHA256: fmt.Sprintf("%064x", i+1), SizeBytes: int64(i)}
			}
			for i := range 256 {
				key := fmt.Sprintf("part-%03d", i)
				s.FanOut.Pieces = append(s.FanOut.Pieces, contract.FanOutPiece{Key: key, Args: []string{key}})
				if large {
					s.Files[piecePrefix+key+"/file/0000"] = contract.FileRef{SHA256: fmt.Sprintf("%064x", 8192+i), SizeBytes: 123}
				}
			}
			req := command.Request{Op: command.Submit, Epoch: 1, RetryID: "create"}
			in, raw := captureAdmin(t, req, s)
			if large && len(raw) < 32<<20 {
				t.Fatal("short shared manifest")
			}
			f := testChoices(e)
			x, _, err := e.begin(ctx, in, bytes.NewReader(raw), f, false)
			if err != nil {
				t.Fatal(err)
			}
			decision := finishCommand(t, x)
			checkDecision(t, in, raw, decision)
			if err := x.publish(ctx, in, decision); err != nil {
				t.Fatal(err)
			}
			checkPools(t, e)
			root := e.data.Current()
			peer := testExecutor(t, t.TempDir(), false)
			commandBase(t, peer)
			replay, _, err := peer.begin(ctx, in, bytes.NewReader(raw), decision, true)
			if err != nil {
				t.Fatal(err)
			}
			if err := replay.publish(ctx, in, finishCommand(t, replay)); err != nil {
				t.Fatal(err)
			}
			if peer.data.Current() != root || peer.data.Stats().Peak[2] == 0 || !reflect.DeepEqual(replay.receipt, x.receipt) {
				t.Fatal("independent apply differs from preparation")
			}
			checkPools(t, peer)
			if err := peer.data.Close(); err != nil {
				t.Fatal(err)
			}
			if root.Bytes > int64(len(raw))+16<<20 {
				t.Fatalf("expanded manifest: %d", root.Bytes)
			}
			if err := e.data.Close(); err != nil {
				t.Fatal(err)
			}
			e = testExecutor(t, dir, false)
			if e.data.Current() != root {
				t.Fatal("reload changed published root")
			}
			id := derivedID(f.Seed, "job", 0)
			normalized, err := prepare(s)
			if err != nil {
				t.Fatal(err)
			}
			fingerprint := store.Fingerprint(s)
			bare := normalized
			bare.Files = nil
			// Standalone expansion with the large dictionary factored out.
			// Compare each ordinary row, then the shared bytes and every
			// declared overlay separately, without 256 copies in the oracle.
			standalone := prepareJobs(bare, fingerprint, "")
			now := time.Unix(0, f.Clock).UTC()
			for i, j := range standalone {
				j.ID = derivedID(f.Seed, "job", uint64(i))
				if i != 0 {
					j.Parent = id
					standalone[0].Children[i-1] = j.ID
				}
			}
			q := &Queue{clock: contract.NewFakeClock(now)}
			w, err := q.stage(func(w *txn) error { q.createJobs(w, standalone); return nil })
			if err != nil {
				t.Fatal(err)
			}
			var ledger int64
			var after paged.Key
			after.Space = paged.Event
			compare := func(e *executor) {
				t.Helper()
				if err := e.data.Read(ctx, func(v *paged.View) error {
					for i, id := range w.order {
						j, err := loadJob(v, id)
						if err != nil {
							return err
						}
						want := w.jobs[id]
						want.Revision++
						want.Spec.Files = nil
						gotRaw, _ := json.Marshal(j.Job)
						wantRaw, _ := json.Marshal(want)
						if !bytes.Equal(gotRaw, wantRaw) || j.PieceNumber != uint64(i) || j.SpecRef != root.Sequence {
							t.Fatalf("job %d: %s want %s", i, gotRaw, wantRaw)
						}
						ledger++
						var data bytes.Buffer
						if err := store.CopyColumn(v, store.Ledger, ledger, "data", &data); err != nil {
							return err
						}
						var entry contract.LedgerEntry
						if err := json.Unmarshal(data.Bytes(), &entry); err != nil || !entry.At.Equal(w.now) || entry.Kind != "state" || entry.State != string(want.State) || entry.Reason != w.notes[id] {
							t.Fatalf("ledger %d: %s want %s %s", ledger, data.Bytes(), want.State, w.notes[id])
						}
						if j.Revision == 1 && (i == 0 || i == 1 || i == 256) {
							files := s.Files
							if i != 0 {
								files = pieceFiles(s.Files, j.Piece)
							}
							count := 0
							if err := j.streamFiles(v, func(name string, ref contract.FileRef) error {
								if files[name] != ref {
									t.Fatalf("job %d file %.32s: %+v", i, name, ref)
								}
								count++
								return nil
							}); err != nil {
								return err
							}
							if count != len(files) {
								t.Fatalf("job %d files %d want %d", i, count, len(files))
							}
						}
						if large && i > 0 && j.Revision == 1 {
							it := fileCursor{key: paged.Key{Space: paged.Manifest, Owner: j.SpecRef, Seq: uint64(i)}}
							if err := it.advance(v); err != nil || !it.valid || it.file.Name != "file/0000" || it.file.Ref != s.Files[piecePrefix+j.Piece+"/file/0000"] {
								t.Fatalf("piece %d overlay %v", i, err)
							}
						}
					}
					return nil
				}); err != nil {
					t.Fatal(err)
				}
				var err error
				i := 0
				after, err = e.data.Subscribe(ctx, after, func(_ context.Context, v *paged.View, row paged.Record) (bool, error) {
					var event contract.Event
					if err := readJSON(v, row.Key, &event); err != nil {
						return false, err
					}
					want := w.jobs[w.order[i]]
					if event.Index != i || event.Job != want.ID || event.Revision != want.Revision || event.State != want.State || event.Seq != v.Root().Sequence {
						t.Fatalf("event %d: %+v", i, event)
					}
					i++
					return i < len(w.order), nil
				})
				if err != nil || i != 257 {
					t.Fatalf("events %d: %v", i, err)
				}
				if err := e.data.Read(ctx, func(v *paged.View) error {
					var binding store.Submission
					if found, err := pagedRow(v, store.Submissions, store.SubmissionID(s.Project, s.SubmissionKey), &binding); err != nil || !found || binding.Job != id || binding.Fingerprint != fingerprint {
						t.Fatalf("key binding %+v %v", binding, err)
					}
					seen := now
					if w.jobs[id].State.Terminal() {
						seen = w.now
					}
					for _, ref := range s.Files {
						var file store.File
						if found, err := pagedRow(v, store.Files, ref.SHA256, &file); err != nil || !found || file.FileRef != ref || !file.Seen.Equal(seen) {
							t.Fatalf("file index %+v want %+v seen %v: %v", file, ref, seen, err)
						}
					}
					return nil
				}); err != nil {
					t.Fatal(err)
				}
				checkPools(t, e)
			}
			compare(e)
			q.jobs = w.jobs
			for _, op := range []command.Op{command.Pause, command.Resume, command.Cancel} {
				req := command.Request{Op: op, First: id[:7]}
				var body any
				switch op {
				case command.Pause:
					body = contract.PauseJobRequest{Reason: "hold"}
				case command.Resume:
					body = contract.ResumeJobRequest{IfRevision: 1}
				}
				q.clock = contract.NewFakeClock(time.Unix(0, testChoices(e).Clock).UTC())
				w, err = q.stage(func(tx *txn) error {
					j := tx.job(id)
					switch op {
					case command.Pause:
						q.pause(tx, j, contract.JobPause{Reason: "hold"})
					case command.Resume:
						q.resume(tx, j)
					case command.Cancel:
						q.cancel(tx, j, "cancel requested")
					}
					return nil
				})
				if err != nil {
					t.Fatal(err)
				}
				jobCommand(t, e, req, body)
				compare(e)
				q.jobs = w.jobs
			}
		})
	}
}

// Reopen after every durable checkpoint, including the last one before
// publication. A lost local acknowledgement may repeat the call, never
// a range of completed work or a visible queue mutation.
func TestCommandCascadeRecovery(t *testing.T) {
	ctx := t.Context()
	source := newEnv(t)
	var ids []string
	for i := range 25 {
		job := spec("stage", fmt.Sprint(i))
		job.Outputs = map[string]string{"out": "result"}
		if i != 0 {
			job.After = &contract.PieceDependency{Job: ids[i-1], Outputs: map[string]string{"in": "out"}}
		}
		ids = append(ids, source.submit(job).ID)
	}
	e, _, _ := migrateCommands(t, source)
	base := e.data.Current()
	next := base.Position
	next.Index++
	if err := e.data.Update(ctx, base, next, func(b *paged.Batch) error {
		return putJSON(b, paged.Key{Space: paged.Fence, Owner: 1}, command.Epoch{Number: 1, RetryThrough: 1 << 62})
	}); err != nil {
		t.Fatal(err)
	}
	base = e.data.Current()
	dir := t.TempDir()
	limits := paged.Limits{DiskBytes: 512 << 20, SnapshotBytes: 128 << 20, PinnedBytes: 256 << 20, Lifetime: time.Minute}
	if err := store.CopyPagedSeed(ctx, e.data, dir, limits, base); err != nil {
		t.Fatal(err)
	}
	in, raw := captureAdmin(t, command.Request{Op: command.Cancel, First: ids[0][:8], Epoch: 1, RetryID: "cancel"}, nil)
	f := testChoices(e)
	f.Clock = source.clock.Now().UnixNano()
	original, _, err := e.begin(ctx, in, bytes.NewReader(raw), f, false)
	if err != nil {
		t.Fatal(err)
	}
	want := finishCommand(t, original)
	checkDecision(t, in, raw, want)
	if err := original.publish(ctx, in, want); err != nil {
		t.Fatal(err)
	}
	cancel, err := source.q.Cancel(ctx, ids[0][:8])
	if err != nil {
		t.Fatal(err)
	}
	var ack contract.Cancellation
	if err := json.Unmarshal(original.receipt.Result, &ack); err != nil || !reflect.DeepEqual(ack, cancel) {
		t.Fatalf("ack %+v want %+v: %v", ack, cancel, err)
	}
	const stall = time.Second
	clock := contract.NewFakeClock(t0)
	var applyPeak int64
	var repeated int
	var longest time.Duration
	interrupted := errors.New("interrupt before checkpoint")
	for step := uint64(1); step <= want.Steps+1; step++ {
		restart := testExecutor(t, dir, true)
		x, _, err := restart.begin(ctx, in, bytes.NewReader(raw), want, true)
		if err != nil {
			t.Fatal(err)
		}
		// Inject storage latency shorter than one local deadline, but
		// cumulatively much longer than any single deadline.
		clock.Advance(stall / 4)
		deadline, cancelStep := context.WithTimeout(ctx, stall)
		start := time.Now()
		var before paged.Cursor
		// Roll back each executor edit once, including any partial output.
		// Copy and measurement steps use no callback and commit directly.
		seal, done, err := restart.data.Step(deadline, x.binding, want.Steps, func(b *paged.Batch, c *paged.Cursor) (bool, error) {
			before = *c
			if _, err := x.run(b, c); err != nil {
				return false, err
			}
			return false, interrupted
		})
		if errors.Is(err, interrupted) {
			repeated++
			seal, done, err = restart.data.Step(deadline, x.binding, want.Steps, func(b *paged.Batch, c *paged.Cursor) (bool, error) {
				if *c != before {
					t.Fatalf("partial edit at %d", step)
				}
				return x.run(b, c)
			})
		}
		longest = max(longest, time.Since(start))
		cancelStep()
		if seal.Steps != min(step, want.Steps) {
			t.Fatalf("repeated work: step %d resumed at %d", step, seal.Steps)
		}
		if err != nil || done != (step >= want.Steps) || done && seal != original.seal {
			t.Fatalf("checkpoint %d/%d: done=%v err=%v", step, want.Steps, done, err)
		}
		if restart.data.Current() != base {
			t.Fatalf("premature switch at %d", step)
		}
		if err := restart.data.Read(ctx, func(v *paged.View) error {
			if err := v.Copy(x.key, io.Discard); !errors.Is(err, paged.ErrMissing) {
				t.Fatalf("premature receipt %d: %v", step, err)
			}
			for _, id := range []string{ids[0], ids[len(ids)-1]} {
				j, err := loadJob(v, id)
				if err != nil || j.State != contract.StateQueued {
					t.Fatalf("partial cascade %d %s %v", step, id, err)
				}
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		applyPeak = max(applyPeak, restart.data.Stats().Peak[2])
		if step > want.Steps {
			if got, done, err := x.step(ctx); err != nil || !done || got != want {
				t.Fatalf("sealed replay: %v", err)
			}
			if err := x.publish(ctx, in, want); err != nil {
				t.Fatal(err)
			}
		}
		if err := restart.data.Close(); err != nil {
			t.Fatal(err)
		}
	}
	if repeated < len(ids) || longest >= stall || clock.Now().Sub(t0) < 20*stall || applyPeak == 0 || applyPeak > 32<<20 {
		t.Fatalf("duration %s apply peak %d", clock.Now().Sub(t0), applyPeak)
	}
	t.Logf("restart boundaries=%d rollbacks=%d simulated elapsed=%s stall=%s longest step including retry=%s apply peak=%d", want.Steps, repeated, clock.Now().Sub(t0), stall, longest, applyPeak)
	final := testExecutor(t, dir, true)
	if final.data.Current() != e.data.Current() {
		t.Fatal("different root on resumed replay")
	}
	if _, r, err := final.begin(ctx, in, bytes.NewReader(raw), testChoices(final), false); err != nil || r == nil || !reflect.DeepEqual(*r, original.receipt) {
		t.Fatalf("receipt retry: %+v %v", r, err)
	}
	if err := final.data.Read(ctx, func(v *paged.View) error {
		var receipts int
		key := paged.Key{Space: paged.Receipt}
		for {
			r, err := v.Next(key)
			if err == io.EOF || err == nil && r.Space != paged.Receipt {
				break
			}
			if err != nil {
				return err
			}
			receipts++
			key = r.Key
		}
		if receipts != 1 {
			t.Fatalf("receipts %d", receipts)
		}
		for _, id := range ids {
			j, err := loadJob(v, id)
			if err != nil {
				return err
			}
			want := source.q.storedJob(id)
			if !reflect.DeepEqual(&j.Job, want) {
				t.Fatalf("cascade differs for %s: %+v want %+v", id, j.Job, want)
			}
		}
		return v.Verify()
	}); err != nil {
		t.Fatal(err)
	}
	checkPools(t, final)
}

func TestCommandJobHistory(t *testing.T) {
	for _, n := range []int{1, 32} {
		t.Run(fmt.Sprint(n), func(t *testing.T) {
			ctx := t.Context()
			source := newEnv(t)
			for i := range n {
				if err := source.q.SetReceiver(ctx, "p", fmt.Sprintf("hook%02d", n-i), contract.Receiver{Event: contract.EventSubmitted, URL: "https://example.invalid/submit"}); err != nil {
					t.Fatal(err)
				}
			}
			if err := source.q.SetReceiver(ctx, "p", "done", contract.Receiver{URL: "https://example.invalid/done"}); err != nil {
				t.Fatal(err)
			}
			replica, journal, seed := migrateCommands(t, source)
			ref := testExecutor(t, t.TempDir(), false)
			digest := func(e *executor) [32]byte {
				var sum [32]byte
				if err := e.data.Read(ctx, func(v *paged.View) error {
					var err error
					sum, err = store.PagedDigest(v)
					return err
				}); err != nil {
					t.Fatal(err)
				}
				return sum
			}
			apply := func(req command.Request, body any, standaloneErr error) decisionReceipt {
				t.Helper()
				if standaloneErr != nil {
					t.Fatal(standaloneErr)
				}
				in, raw := captureAdmin(t, req, body)
				f := testChoices(replica)
				f.Clock = source.clock.Now().UnixNano()
				x, _, err := replica.begin(ctx, in, bytes.NewReader(raw), f, false)
				if err != nil {
					t.Fatal(err)
				}
				got := finishCommand(t, x)
				checkDecision(t, in, raw, got)
				if err := x.publish(ctx, in, got); err != nil {
					t.Fatal(err)
				}
				if err := journal.CatchUp(ctx, seed, ref.data); err != nil {
					t.Fatal(err)
				}
				if digest(replica) != digest(ref) {
					t.Fatalf("different standalone cells including ledger, changes, file index, receiver obligations and counters at %v", req.Op)
				}
				source.clock.Advance(time.Second)
				return x.receipt
			}
			submit := func(s contract.Spec) string {
				t.Helper()
				r := contract.SubmitRequest{Spec: s, NotifyTarget: "done"}
				a := foldSubmission(r)
				if err := source.q.prepareSubmission(ctx, a); err != nil {
					t.Fatal(err)
				}
				a.jobs[0].ID = derivedID(testChoices(replica).Seed, "job", 0)
				rows, err := source.q.local().producerRows(s.After)
				if err != nil {
					t.Fatal(err)
				}
				source.q.mu.Lock()
				j, err := source.q.local().admit(a, rows)
				source.q.mu.Unlock()
				result := apply(command.Request{Op: command.SubmitNotify, First: "done"}, s, err)
				if string(result.Result) != fmt.Sprintf("%q", j.ID) {
					t.Fatalf("submission receipt %s", result.Result)
				}
				return j.ID
			}
			s := spec("produce")
			s.SubmissionKey = "root"
			s.Outputs = map[string]string{"out": "result"}
			id := submit(s)
			parent := id
			for i := range 1 + n/8 {
				consumer := spec("consume", fmt.Sprint(i))
				consumer.Outputs = s.Outputs
				consumer.After = &contract.PieceDependency{Job: parent, Outputs: map[string]string{"in": "out"}}
				parent = submit(consumer)
			}
			short := id[:8]
			pause := contract.PauseJobRequest{Reason: "maintenance"}
			_, err := source.q.Pause(ctx, short, pause)
			apply(command.Request{Op: command.Pause, First: short}, pause, err)
			resume := contract.ResumeJobRequest{IfRevision: 1}
			_, err = source.q.Resume(ctx, short, resume)
			apply(command.Request{Op: command.Resume, First: short}, resume, err)
			_, err = source.q.Cancel(ctx, short)
			apply(command.Request{Op: command.Cancel, First: short}, nil, err)
			_, err = source.q.CancelKey(ctx, "p", "never")
			apply(command.Request{Op: command.CancelKey}, map[string]string{"project": "p", "submission_key": "never"}, err)
			late := spec("ignored")
			late.SubmissionKey = "never"
			receipt, _ := jobCommand(t, replica, command.Request{Op: command.Submit}, late)
			var lateID string
			if err := json.Unmarshal(receipt.Result, &lateID); err != nil {
				t.Fatal(err)
			}
			if err := replica.data.Read(ctx, func(v *paged.View) error {
				j, err := loadJob(v, lateID)
				if err != nil || j.State != contract.StateCancelled || j.Reason != "cancelled before submission" {
					t.Fatalf("reservation: %+v %v", j, err)
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			checkPools(t, replica)
		})
	}
}

func TestCommandJobResolution(t *testing.T) {
	t.Run("many selected outputs", func(t *testing.T) {
		e := newEnv(t)
		producer := spec("producer")
		producer.Outputs = map[string]string{}
		files := contract.FileManifest{}
		for i := range 768 {
			name := fmt.Sprintf("out%03d", i)
			producer.Outputs[name] = name
			files[name] = ref(i + 1)
		}
		id := e.submit(producer).ID
		j := e.stored(id)
		j.State, j.FinishedAt, j.Outputs = contract.StateSucceeded, tptr(e.clock.Now()), files
		if err := e.q.write(func(tx *store.Tx) error { return tx.PutJob(&j) }); err != nil {
			t.Fatal(err)
		}
		replica, journal, _ := migrateCommands(t, e)
		if err := journal.Close(); err != nil {
			t.Fatal(err)
		}
		e.reopen()
		child := spec("consume")
		child.After = &contract.PieceDependency{Job: id, Outputs: map[string]string{}}
		for i := range 64 {
			child.After.Outputs[fmt.Sprintf("input_%04d", i)] = fmt.Sprintf("out%03d", i*12)
		}
		standalone := e.stored(e.submit(child).ID)
		if standalone.Dependency == nil || len(standalone.Dependency.Files) != 64 {
			t.Fatal("standalone did not resolve all inputs")
		}
		receipt, _ := jobCommand(t, replica, command.Request{Op: command.Submit}, child)
		var consumer string
		if err := json.Unmarshal(receipt.Result, &consumer); err != nil {
			t.Fatal(err)
		}
		if err := replica.data.Read(t.Context(), func(v *paged.View) error {
			got, err := loadJob(v, consumer)
			if err != nil {
				return err
			}
			if !reflect.DeepEqual(got.Dependency, standalone.Dependency) {
				t.Fatal("selected inputs differ")
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	})
	ctx := t.Context()
	for _, state := range []contract.JobState{contract.StateSucceeded, contract.StateFailed, contract.StateCancelled} {
		t.Run(string(state), func(t *testing.T) {
			e := newEnv(t)
			producer := spec("producer")
			producer.Outputs = map[string]string{"result": "result"}
			root := e.submit(producer)
			child := spec("child")
			child.Class = "production"
			child.After = &contract.PieceDependency{Job: root.ID, Outputs: map[string]string{"input": "result"}}
			id := e.submit(child).ID
			j := e.stored(root.ID)
			j.State = state
			j.FinishedAt = tptr(e.clock.Now())
			if state == contract.StateSucceeded {
				j.Outputs = contract.FileManifest{"result": ref(1)}
			}
			if err := e.q.write(func(tx *store.Tx) error { return tx.PutJob(&j) }); err != nil {
				t.Fatal(err)
			}
			replica, journal, _ := migrateCommands(t, e)
			if err := journal.Close(); err != nil {
				t.Fatal(err)
			}
			e.reopen()
			f := testChoices(replica)
			f.Clock = e.clock.Now().UnixNano()
			in, err := (command.Event{Op: command.ResolveOpened}).Input()
			if err != nil {
				t.Fatal(err)
			}
			x, _, err := replica.begin(ctx, in, bytes.NewReader(nil), f, false)
			if err != nil {
				t.Fatal(err)
			}
			result := finishCommand(t, x)
			checkDecision(t, in, nil, result)
			if err := x.publish(ctx, in, result); err != nil {
				t.Fatal(err)
			}
			if err := replica.data.Read(ctx, func(v *paged.View) error {
				got, err := loadJob(v, id)
				if err != nil {
					return err
				}
				// Opening can immediately schedule a separate planning pass.
				// Compare the resolution commit before that pass moves StartWait.
				commits, err := e.q.db.Changes(f.Sequence, 1)
				if err != nil || len(commits) != 1 {
					t.Fatalf("resolve commit: %v", err)
				}
				for _, ch := range commits[0].Changes {
					if ch.Table != store.Jobs || ch.ID != id {
						continue
					}
					raw, _ := json.Marshal(got.Job)
					if !bytes.Equal(raw, ch.Data) {
						t.Fatalf("resolve: %s want %s", raw, ch.Data)
					}
					return nil
				}
				t.Fatal("missing resolved child")
				return nil
			}); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestCommandMigratedJobs(t *testing.T) {
	t.Run("shared input manifest", func(t *testing.T) {
		source := newEnv(t)
		large := spec("shared")
		files := contract.FileManifest{}
		for i := range 600 {
			files[fmt.Sprintf("%04d/%s", i, strings.Repeat("x", 8192))] = ref(i + 1)
		}
		large.SharedInputs = map[string]contract.SharedInput{"data": {NAS: "archive", Manifest: files}}
		shared := source.submit(large)
		other := source.submit(spec("other"))
		e, _, _ := migrateCommands(t, source)
		reason := strings.Repeat("maintenance", 8192)
		for _, id := range []string{other.ID, shared.ID} {
			if id == shared.ID {
				jobCommand(t, e, command.Request{Op: command.Pause, First: id[:8]}, contract.PauseJobRequest{Reason: reason})
			}
			jobCommand(t, e, command.Request{Op: command.Cancel, First: id[:8]}, nil)
			if err := e.data.Read(t.Context(), func(v *paged.View) error {
				j, err := loadJob(v, id)
				if err != nil {
					return err
				}
				if j.State != contract.StateCancelled {
					t.Fatal(j.State)
				}
				if id == shared.ID && (!reflect.DeepEqual(j.Spec.SharedInputs, large.SharedInputs) || j.Pause == nil || j.Pause.Reason != reason) {
					t.Fatal("shared input or pause reason changed")
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
		}
	})
	ctx := t.Context()
	source := newEnv(t)
	s := spec("large")
	s.SubmissionKey = "imported"
	s.Files = contract.FileManifest{}
	for i := range 600 {
		s.Files[fmt.Sprintf("%04d/%s", i, strings.Repeat("x", 8192))] = ref(1)
	}
	source.blobs.add(ref(1))
	id := source.submit(s).ID
	if err := source.q.write(func(tx *store.Tx) error {
		return tx.PutSubmission(&store.Submission{Project: s.Project, Key: s.SubmissionKey, Legacy: author.LegacyFingerprint(s), Job: id})
	}); err != nil {
		t.Fatal(err)
	}
	e, _, _ := migrateCommands(t, source)
	receipt, decision := jobCommand(t, e, command.Request{Op: command.Submit}, s)
	op, _, err := ownRequest(ctx, "submit", contract.SubmitRequest{Spec: s})
	if err != nil || op.Digest != decision.Semantic || string(receipt.Result) != fmt.Sprintf("%q", id) {
		t.Fatalf("imported repeat: %s %v", receipt.Result, err)
	}
	jobCommand(t, e, command.Request{Op: command.Pause, First: id[:8]}, contract.PauseJobRequest{Reason: "hold"})
	jobCommand(t, e, command.Request{Op: command.CancelKey}, map[string]string{"project": s.Project, "submission_key": s.SubmissionKey})
	if err := e.data.Read(ctx, func(v *paged.View) error {
		j, err := loadJob(v, id)
		if err != nil || j.State != contract.StateCancelled {
			t.Fatalf("migrated job: %v", err)
		}
		count := 0
		if err := j.streamFiles(v, func(name string, f contract.FileRef) error {
			if s.Files[name] != f {
				t.Fatal("manifest changed")
			}
			count++
			return nil
		}); err != nil {
			return err
		}
		if count != len(s.Files) {
			t.Fatalf("%d migrated files", count)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func TestCommandJobCustody(t *testing.T) {
	for _, op := range []command.Op{command.Pause, command.Cancel} {
		t.Run(fmt.Sprint(op), func(t *testing.T) {
			e := newEnv(t)
			id := e.submit(spec("busy")).ID
			attempt := e.start("worker", "session")
			if op == command.Cancel {
				e.q.mu.Lock()
				a := *e.q.attempts[store.AttemptID(attempt)]
				e.q.mu.Unlock()
				a.Kept = contract.FileManifest{}
				for i := range 600 {
					a.Kept[fmt.Sprintf("%04d/%s", i, strings.Repeat("x", 8192))] = ref(1)
				}
				// Expiry ends result authority. Older grants can still await
				// release even after the next start, across many retries.
				j := e.stored(id)
				j.Attempt = 81
				a.Ref.Attempt, attempt.Attempt = j.Attempt, j.Attempt
				if err := e.q.write(func(tx *store.Tx) error {
					if err := tx.PutJob(&j); err != nil {
						return err
					}
					for n := 1; n < j.Attempt; n++ {
						old := a
						old.Ref.Attempt, old.Kept = n, nil
						old.Machine = fmt.Sprintf("worker%d", n)
						old.ExpiredAt, old.EndedAt = &a.GrantedAt, &a.GrantedAt
						old.Outcome = contract.OutcomeHostFault
						if err := tx.PutAttempt(&old); err != nil {
							return err
						}
					}
					return tx.PutAttempt(&a)
				}); err != nil {
					t.Fatal(err)
				}
			}
			engine, _, _ := migrateCommands(t, e)
			req := command.Request{Op: op, First: id[:8]}
			var body any
			switch op {
			case command.Pause:
				body = contract.PauseJobRequest{Reason: "hold", Yield: true, ConfirmRestart: true, Project: "p", IfAttempt: &attempt.Attempt}
			}
			reply, _ := jobCommand(t, engine, req, body)
			if op == command.Cancel {
				var ack contract.Cancellation
				if err := json.Unmarshal(reply.Result, &ack); err != nil || ack.Release == nil || *ack.Release != "pending" {
					t.Fatalf("cancel ack: %s", reply.Result)
				}
			}
			if err := engine.data.Read(t.Context(), func(v *paged.View) error {
				j, err := loadJob(v, id)
				if err != nil || j.State != contract.StateStopping {
					t.Fatalf("job: %+v %v", j, err)
				}
				var a store.PagedAttempt
				ok, err := pagedRow(v, store.Attempts, store.AttemptID(attempt), &a)
				if err != nil || !ok || !a.Live() || a.Stop == nil || (op == command.Cancel) != (a.Stop.Cause == contract.StopCancel) {
					t.Fatalf("attempt: %+v %v", a, err)
				}
				if op == command.Cancel {
					var last store.ManifestFile
					if err := readJSON(v, paged.Key{Space: paged.Attempt, Owner: a.KeptRef, Ordinal: 600}, &last); err != nil || last.Ref != ref(1) {
						t.Fatalf("lost retained files: %v", err)
					}
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestCommandPieceCancellation(t *testing.T) {
	ctx := t.Context()
	source := newEnv(t)
	split := spec("split")
	split.FanOut = &contract.FanOut{Pieces: []contract.FanOutPiece{{Key: "a"}, {Key: "b"}}}
	split.Outputs = map[string]string{"out": "out"}
	parent := source.submit(split)
	consumer := spec("use")
	consumer.After = &contract.PieceDependency{Job: parent.ID, Piece: "a", Outputs: map[string]string{"in": "out"}}
	pieceConsumer := source.submit(consumer)
	consumer.After = &contract.PieceDependency{Job: parent.ID, Outputs: map[string]string{"in": "a/out"}}
	wholeConsumer := source.submit(consumer)
	first := parent.FanOut.Children[0]
	checkpoint := &store.Checkpoint{Generation: 1, Files: contract.FileManifest{}, At: source.clock.Now()}
	for i := range 700 {
		checkpoint.Files[fmt.Sprintf("file%03d", i)] = ref(i + 1)
	}
	source.q.mu.Lock()
	err := source.q.tx(func(w *txn) error {
		w.job(first).Checkpoint = checkpoint
		w.see = append(w.see, refs(checkpoint.Files)...)
		return nil
	})
	source.q.mu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	source.clock.Advance(time.Hour)
	e, _, _ := migrateCommands(t, source)
	for _, piece := range parent.FanOut.Children {
		f := testChoices(e)
		f.Clock = source.clock.Now().UnixNano()
		in, raw := captureAdmin(t, command.Request{Op: command.Cancel, First: piece[:8]}, nil)
		x, _, err := e.begin(ctx, in, bytes.NewReader(raw), f, false)
		if err != nil {
			t.Fatal(err)
		}
		got := finishCommand(t, x)
		checkDecision(t, in, raw, got)
		if err := x.publish(ctx, in, got); err != nil {
			t.Fatal(err)
		}
		if _, err := source.q.Cancel(ctx, piece); err != nil {
			t.Fatal(err)
		}
		if err := e.data.Read(ctx, func(v *paged.View) error {
			if piece == first {
				if err := source.q.db.Read(func(tx *store.Tx) error {
					for _, f := range checkpoint.Files {
						var want, got store.File
						ok, err := tx.Get(store.Files, f.SHA256, &want)
						if err != nil || !ok || !want.Seen.Equal(source.clock.Now()) {
							t.Fatalf("standalone retention %v: %v", want.Seen, err)
						}
						ok, err = pagedRow(v, store.Files, f.SHA256, &got)
						if err != nil || !ok || got != want {
							t.Fatalf("checkpoint retention %v want %v: %v", got.Seen, want.Seen, err)
						}
					}
					return nil
				}); err != nil {
					return err
				}
			}
			for _, id := range []string{parent.ID, piece, pieceConsumer.ID, wholeConsumer.ID} {
				j, err := loadJob(v, id)
				if err != nil {
					return err
				}
				actual, _ := json.Marshal(j.Job)
				want, _ := json.Marshal(source.q.storedJob(id))
				if !bytes.Equal(actual, want) {
					t.Fatalf("piece cancellation: %s want %s", actual, want)
				}
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
}
