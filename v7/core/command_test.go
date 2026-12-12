package core

import (
	"bytes"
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
		e.versions[2] = program{decode: func(command.Input, []byte) (*adminCommand, error) {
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
