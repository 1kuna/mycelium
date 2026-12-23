package core

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	prng "math/rand/v2"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/iotest"
	"testing/synctest"
	"time"

	"modernc.org/sqlite"

	"mycelium/v7/api"
	"mycelium/v7/author"
	"mycelium/v7/contract"
	environment "mycelium/v7/env"
	"mycelium/v7/install"
	"mycelium/v7/internal/command"
	"mycelium/v7/internal/launch"
	"mycelium/v7/internal/memberfs"
	"mycelium/v7/internal/paged"
	"mycelium/v7/internal/testhost"
	"mycelium/v7/plan"
	"mycelium/v7/shared"
	"mycelium/v7/store"
)

// Tests use the stored result to compare execution and replay. Serving
// callers read receipts after the writer turn in Member.request.
func (x *execution) publish(ctx context.Context, in command.Input, committed command.Facts) error {
	if err := x.commit(ctx, in, committed); err != nil {
		return err
	}
	if x.receipt.Result != nil {
		return nil
	}
	return x.owner.data.ReadControl(ctx, func(v *paged.View) error { return readJSON(v, x.key, &x.receipt) })
}

// Keep reads explicit too. A new authority method must make a deliberate
// choice even if the old term-bound leader implements it immediately.
func TestCommandAuthority(t *testing.T) {
	t.Parallel()
	writes := map[string]command.Op{
		"Submit": command.Submit, "Cancel": command.Cancel, "CancelKey": command.CancelKey,
		"WithdrawReplica": command.WithdrawReplica,
		"AttachNotify":    command.AttachNotify, "Reprioritize": command.Reprioritize, "Pause": command.Pause, "Resume": command.Resume, "AddExtension": command.AddExtension,
		"SetReceiver": command.SetReceiver, "Leave": command.Leave, "SetHostOff": command.SetHostOff,
		"SetPolicy": command.SetPolicy, "SetParity": command.SetParity, "SetSetting": command.SetSetting,
		"Checkin": command.Checkin, "Complete": command.Complete, "PublishCheckpoint": command.PublishCheckpoint,
		"AppendLogs": command.AppendLogs, "Sleep": command.Sleep, "Tick": command.Tick,
		"FileStored": command.FileStored, "FileReused": command.FileReused, "RecordStoreRefusal": command.RecordStoreRefusal,
		"CondemnFiles": command.CondemnFiles, "FinishFileSweep": command.FinishFileSweep,
		"RecordCompletionDelivery": command.RecordCompletionDelivery, "RecordSubmissionDelivery": command.RecordSubmissionDelivery,
	}
	writes["PublishEvidence"] = command.WorkerInventory
	authority := reflect.TypeFor[interface {
		queueAuthority
		contract.WorkerTransfer
	}]()
	for i := range authority.NumMethod() {
		name := authority.Method(i).Name
		switch name {
		case "FetchLaunch", "FetchDetails", "FetchPrefetch", "FetchDemand", "ConfirmDemand", "IdleRelease", "PreviewReplicas", "Job", "Wait", "Logs", "Ledger", "View", "CapacityHistory", "Extension", "Extensions",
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
	t.Parallel()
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
		op := requestDigest(t, "checkin", []any{report.Machine, report.Session, report.Ledger, report.Round})
		other := requestDigest(t, "complete", report)
		if op == other {
			t.Fatal("method missing from digest")
		}
		if index == 0 {
			original, wire = op, in.Digest
		}
		var record bytes.Buffer
		facts := command.Facts{Canonicalizer: 1, Semantic: op}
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
	t.Parallel()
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
	semantic := requestDigest(t, "add-extension", ext)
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
	facts := command.Facts{Canonicalizer: 1, Semantic: semantic}
	if _, err := spool.Seek(0, io.SeekStart); err != nil {
		t.Fatal(err)
	}
	// Decode the framed record as it is encoded. Keep the original spool
	// for executor replay and avoid another full-size intermediate.
	record, encoded := io.Pipe()
	done := make(chan struct{})
	go func() {
		defer close(done)
		encoded.CloseWithError(in.Encode(encoded, spool, facts))
	}()
	defer func() {
		record.Close()
		<-done
	}()
	const recordLimit = command.MaxBody + 1024 + 16*128
	wire := io.LimitedReader{R: record, N: recordLimit + 1}
	h := sha256.New()
	restored, f, err := command.Decode(h, &wire)
	if wire.N == 0 {
		t.Fatalf("amplified registration: more than %d bytes", recordLimit)
	}
	if err != nil || f != facts || restored != in || [32]byte(h.Sum(nil)) != in.Digest {
		t.Fatalf("recovery: %v", err)
	}
	// Drive the same captured request through the executor.
	replica := testExecutor(t, t.TempDir())
	commandBase(t, replica)
	run, _, err := replica.begin(t.Context(), in, io.NewSectionReader(spool, 0, command.MaxBody), testChoices(replica), false)
	if err != nil {
		t.Fatal(err)
	}
	result := finishCommand(t, run)
	if result.Semantic != semantic {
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
func testExecutor(t *testing.T, dir string) *executor {
	t.Helper()
	limits := paged.Limits{DiskBytes: 512 << 20, SnapshotBytes: 128 << 20, PinnedBytes: 256 << 20, Lifetime: time.Minute}
	return executorWithLimits(t, dir, limits)
}

// forkProjection copies a committed fixture for independent commands. Tests
// that exercise snapshot installation still use Save and Install.
func forkProjection(t *testing.T, source *executor) *executor {
	t.Helper()
	dir := t.TempDir()
	copyFixtureDB(t, filepath.Join(source.scratch, "projection.db"), filepath.Join(dir, "projection.db"))
	fork := testExecutor(t, dir)
	if fork.data.Current() != source.data.Current() {
		t.Fatal("projection fixture fork changed the published root")
	}
	return fork
}

func copyFixtureDB(t *testing.T, source, dest string) {
	t.Helper()
	db, err := sql.Open("sqlite", source)
	must(t, err)
	_, err = db.ExecContext(t.Context(), "VACUUM INTO ?", dest)
	must(t, errors.Join(err, db.Close()))
}
func executorWithLimits(t *testing.T, dir string, limits paged.Limits) *executor {
	t.Helper()
	s, err := paged.Open(dir, [16]byte{1}, limits)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := s.Close(); err != nil {
			t.Error(err)
		}
	})
	return newCommandExecutor(s, dir, api.Alerts, install.OrderedSetting)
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
	return command.Facts{Canonicalizer: 1, BaseRoot: base.Digest, BaseIndex: base.Index, BaseTerm: base.Term, Sequence: base.Sequence, Index: base.Index + 1, Term: 2, OpenedAt: 10, Clock: 2e9 + int64(base.Sequence), Seed: sha256.Sum256([]byte(fmt.Sprint(base.Sequence))), Verdict: 1}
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

func (x *execution) step(ctx context.Context) (command.Facts, bool, error) {
	return x.checkpoint(x.owner.data.StepIndexed(ctx, x.binding, x.facts.Steps, x.run))
}

// finishCommand uses the grouped checkpoints that the queue uses to prepare
// and replay decisions. stepCommand commits every step on its own.
func finishCommand(t *testing.T, x *execution) command.Facts {
	t.Helper()
	return runCommand(t, x, x.owner.data.AdvanceIndexed)
}

func stepCommand(t *testing.T, x *execution) command.Facts {
	t.Helper()
	return runCommand(t, x, x.owner.data.StepIndexed)
}

func runCommand(t *testing.T, x *execution, advance func(context.Context, paged.Binding, uint64, func(*paged.Batch, *paged.Cursor) (bool, error)) (paged.Seal, bool, error)) command.Facts {
	t.Helper()
	for {
		f, done, err := x.checkpoint(advance(t.Context(), x.binding, x.facts.Steps, x.run))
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
	t.Parallel()
	t.Run("modified pause spool", func(t *testing.T) {
		e := testExecutor(t, t.TempDir())
		commandBase(t, e)
		base := e.data.Current()
		in, raw := captureAdmin(t, command.Request{Op: command.Pause, First: "job"},
			contract.PauseJobRequest{Reason: strings.Repeat("x", 65*paged.PageSize)})
		x, _, err := e.begin(t.Context(), in, bytes.NewReader(raw), testChoices(e), false)
		if err != nil {
			t.Fatal(err)
		}
		raw[len(raw)-3] ^= 1
		for err == nil {
			var done bool
			_, done, err = x.step(t.Context())
			if done {
				t.Fatal("accepted modified pause")
			}
		}
		if !errors.Is(err, paged.ErrCorrupt) || e.data.Current() != base {
			t.Fatalf("modified pause: %v", err)
		}
	})
	ctx := t.Context()
	dir := t.TempDir()
	e := testExecutor(t, dir)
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
	e = testExecutor(t, dir)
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
	e = testExecutor(t, dir)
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

// This test starts a child process, which briefly inherits every open store
// lock, so it cannot run beside tests that reopen a store.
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
	testhost.InheritSlot(child)
	out, err := child.CombinedOutput()
	if err != nil {
		t.Fatalf("replay %v: %s", err, out)
	}
	t.Logf("replay process: %s", out)
}

func runAdminHistory(t *testing.T, dir string, replaying bool) {
	ctx := t.Context()
	dataDir := t.TempDir()
	e := testExecutor(t, dataDir)
	commandBase(t, e)
	// Change both the query plan and object numbers independently of
	// logical contents. SQLite can satisfy the ordered scan from this
	// covering index without visiting the original table.
	if replaying {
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
		e = testExecutor(t, dataDir)
	}
	h := sha256.New()
	var position int
	apply := func(in command.Input, raw []byte) {
		t.Helper()
		position++
		path := filepath.Join(dir, fmt.Sprint(position))
		f := testChoices(e)
		if replaying {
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
		x, _, err := e.begin(ctx, in, bytes.NewReader(raw), f, replaying)
		if err != nil {
			t.Fatal(err)
		}
		got := finishCommand(t, x)
		if !replaying {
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
	if replaying {
		names[0], names[1] = names[1], names[0]
	}
	for _, name := range names {
		files[name] = []byte(doc)
	}
	request(command.Request{Op: command.AddExtension}, contract.Extension{Files: files})
	rev := uint64(0)
	// Freeze the original request bytes independently of new queue defaults.
	const historicalPolicy = `version: 1
tiers:
  - name: production
    selectors: ["*/production"]
  - name: interactive
    selectors: ["*/interactive"]
  - name: deadline
    selectors: ["*/deadline"]
  - name: experiment
    selectors: ["*/*"]
projects: {z: {weight: 1.25}, a: {weight: 2}}
`
	request(command.Request{Op: command.SetPolicy}, contract.PolicyUpdate{ExpectedRevision: &rev, YAML: historicalPolicy})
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
	if sum != "eb433ceab4f529ba4ef54a87390959a46a95db4dc72a6f882bb565f11ba619cb" {
		t.Fatal("command history changed")
	}
}

func migrateCommands(t *testing.T, source *env) (*executor, *store.Journal, *store.DB) {
	return migrateInto(t, source, testExecutor(t, t.TempDir()))
}
func migrateInto(t *testing.T, source *env, replica *executor) (*executor, *store.Journal, *store.DB) {
	t.Helper()
	ctx := t.Context()
	// The paged engine predates shared manifests: give each job its own copy.
	var shared []*store.Job
	must(t, source.q.db.Read(func(tx *store.Tx) error {
		return tx.Jobs("", nil, func(j *store.Job) error {
			if j.Inputs != "" {
				j.Inputs = ""
				shared = append(shared, j)
			}
			return nil
		})
	}))
	if len(shared) > 0 {
		_, err := source.q.db.Write(func(tx *store.Tx) error {
			for _, j := range shared {
				if err := tx.PutJob(j); err != nil {
					return err
				}
			}
			return nil
		})
		must(t, err)
	}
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
	if err := seed.ConvertSeed(ctx, replica.data); err != nil {
		t.Fatal(err)
	}
	return replica, j, seed
}

func TestCommandStandaloneHistory(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	source := newEnv(t)
	source.q.cfg.Register = environment.Register
	replica, j, seed := migrateCommands(t, source)
	ref := testExecutor(t, t.TempDir())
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
	t.Parallel()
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
	return jobCommandAt(t, e, req, body, testChoices(e))
}

func jobCommandAt(t *testing.T, e *executor, req command.Request, body any, choices command.Facts) (decisionReceipt, command.Facts) {
	t.Helper()
	in, raw := captureAdmin(t, req, body)
	x, prior, err := e.begin(t.Context(), in, bytes.NewReader(raw), choices, false)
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
	t.Logf("pool peak %v, pinned %d, busiest step %d reads + %d writes", stats.Peak, stats.PeakPinnedBytes, stats.StepReads, stats.StepWrites)
	if stats.StepReads+stats.StepWrites > paged.StepPages {
		t.Fatalf("step budget exceeded: %+v", stats)
	}
	for i, peak := range stats.Peak {
		if peak > 32<<20 || stats.Current[i] != 0 || stats.Readers != 0 || stats.PinnedBytes != 0 {
			t.Fatalf("pool leak or overrun %+v", stats)
		}
	}
}

func TestSubmissionWhitespace(t *testing.T) {
	t.Parallel()
	// Split escapes and separators across reads, including invalid
	// adjacent tokens that stripping all whitespace would join.
	for input, want := range map[string]string{
		`["a  \"  b\\",  1]`: `["a  \"  b\\", 1]`,
		`[1  2]`:             `[1 2]`,
		`[tr  ue]`:           `[tr ue]`,
	} {
		r := &submissionReader{src: iotest.OneByteReader(strings.NewReader(input))}
		got, err := io.ReadAll(r)
		must(t, err)
		if string(got) != want {
			t.Fatalf("read %q as %q, want %q", input, got, want)
		}
	}
	body := []byte("{  \"name\":\"job\"}")
	req := command.Request{Op: command.Submit, Body: bytes.NewReader(body), Length: int64(len(body))}
	in, _ := captureAdmin(t, req, nil)
	body[2] = '\t'
	_, err := decodeSubmission(t.Context(), in, nil, bytes.NewReader(body))
	if !errors.Is(err, command.ErrIntegrity) {
		t.Fatalf("altered padding: %v", err)
	}
}

func TestCommandJobFanout(t *testing.T) {
	t.Parallel()
	compareJobFanout(t, 17, 4, 128<<10)
}

func compareJobFanout(t *testing.T, fileCount, pieceCount, minBytes int) {
	for _, large := range []bool{false, true} {
		t.Run(fmt.Sprintf("large=%t", large), func(t *testing.T) {
			t.Parallel()
			ctx := t.Context()
			dir := t.TempDir()
			e := testExecutor(t, dir)
			commandBase(t, e)
			s := spec("split", "keep  spaces, \"quotes\" and \\slashes")
			s.SubmissionKey = "batch"
			s.FanOut = &contract.FanOut{}
			s.Files = contract.FileManifest{}
			padding := ""
			if large {
				padding = strings.Repeat("segment/", 1024)
			}
			for i := range fileCount {
				name := fmt.Sprintf("file/%04d", i)
				if i > 0 {
					name += padding
				}
				s.Files[name] = contract.FileRef{SHA256: fmt.Sprintf("%064x", i+1), SizeBytes: int64(i + 1)}
			}
			for i := range pieceCount {
				key := fmt.Sprintf("part-%03d", i)
				s.FanOut.Pieces = append(s.FanOut.Pieces, contract.FanOutPiece{Key: key, Args: []string{key}})
				if large {
					s.Files[piecePrefix+key+"/file/0000"] = contract.FileRef{SHA256: fmt.Sprintf("%064x", 8192+i), SizeBytes: 123}
				}
			}
			req := command.Request{Op: command.Submit, Epoch: 1, RetryID: "create"}
			body, err := json.Marshal(s)
			must(t, err)
			if !large {
				// Wire formatting can exceed the decode window inside a
				// single value. Replay and the standalone oracle must agree.
				pad := bytes.Repeat([]byte(" \n\t"), paged.PageSize*12)
				body = bytes.Replace(body, []byte(`"run":{`), append([]byte(`"run":{`), pad...), 1)
			}
			req.Body, req.Length = bytes.NewReader(body), int64(len(body))
			in, raw := captureAdmin(t, req, nil)
			if large && len(raw) < minBytes {
				t.Fatal("short shared manifest")
			}
			f := testChoices(e)
			x, _, err := e.begin(ctx, in, bytes.NewReader(raw), f, false)
			if err != nil {
				t.Fatal(err)
			}
			// Use the service's grouped checkpoints on the proposer.
			decision, err := x.finishPrivate(ctx)
			must(t, err)
			checkDecision(t, in, raw, decision)
			if err := x.publish(ctx, in, decision); err != nil {
				t.Fatal(err)
			}
			checkPools(t, e)
			root := e.data.Current()
			peer := testExecutor(t, t.TempDir())
			commandBase(t, peer)
			replay, _, err := peer.begin(ctx, in, bytes.NewReader(raw), decision, true)
			if err != nil {
				t.Fatal(err)
			}
			// The ordinary suite replays every step alone. The release sizes
			// replay in groups, as the queue does.
			finish := stepCommand
			if fileCount > 1000 {
				finish = finishCommand
			}
			if err := replay.publish(ctx, in, finish(t, replay)); err != nil {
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
			e = testExecutor(t, dir)
			if e.data.Current() != root {
				t.Fatal("reload changed published root")
			}
			collectCtx, stopCollection := context.WithCancel(ctx)
			var collector sync.WaitGroup
			collector.Go(func() { e.data.RunCollection(collectCtx) })
			defer func() {
				stopCollection()
				collector.Wait()
			}()
			id := derivedID(f.Seed, "job", 0)
			normalized, err := s.PrepareJob()
			if err != nil {
				t.Fatal(err)
			}
			fingerprint := store.Fingerprint(s)
			bare := normalized
			bare.Files = nil
			// Standalone expansion with the large dictionary factored out.
			// Compare each ordinary row, then the shared bytes and every
			// declared overlay separately, without per-piece copies in the oracle.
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
			compare := func(e *executor, sequence uint64) {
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
						if j.Revision == 1 && (i == 0 || i == 1 || i == pieceCount) {
							files := s.Files
							if i != 0 {
								files = pieceFiles(s.Files, j.Piece)
								_, size, err := launchRanges(v, *j)
								if err != nil {
									return err
								}
								want := attemptDisk(&store.Job{Spec: contract.Spec{Files: files}})
								if got := attemptDisk(&store.Job{PagedFileBytes: size}); got != want {
									t.Fatalf("piece %d staged bytes %d want %d", i, got.InputBytes, want.InputBytes)
								}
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
					if event.Index != i || event.Job != want.ID || event.Revision != want.Revision || event.State != want.State || event.Seq != sequence {
						t.Fatalf("event %d: %+v", i, event)
					}
					i++
					return i < len(w.order), nil
				})
				if err != nil || i != pieceCount+1 {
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
			compare(e, e.data.Current().Sequence)
			q.jobs = w.jobs
			for _, op := range []command.Op{command.Reprioritize, command.Pause, command.Resume, command.Cancel} {
				req := command.Request{Op: op, First: id[:7]}
				var body any
				switch op {
				case command.Reprioritize:
					body = contract.PriorityRequest{Project: s.Project, Priority: "urgent"}
				case command.Pause:
					body = contract.PauseJobRequest{Reason: "hold"}
				case command.Resume:
					body = contract.ResumeJobRequest{IfRevision: 1}
				}
				q.clock = contract.NewFakeClock(time.Unix(0, testChoices(e).Clock).UTC())
				w, err = q.stage(func(tx *txn) error {
					j := tx.job(id)
					switch op {
					case command.Reprioritize:
						tx.setPriority(j, "urgent")
						tx.walkPieces(j, priorityChild)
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
				sequence := e.data.Current().Sequence
				ready := renewalChoices(t, e)
				clock := contract.NewFakeClock(time.Unix(0, ready.Clock))
				owner := &terminalOwner{clock: clock, ctx: ctx, term: ready.Term, exec: e}
				member := &Member{clock: clock, opened: readiness{ready.Term, ready.OpenedAt}, memberOwner: owner, exec: e}
				must(t, member.renewFileRetention(ctx))
				compare(e, sequence)
				q.jobs = w.jobs
			}
		})
	}
}

// Reopen after every durable checkpoint, including the last one before
// publication. A lost local acknowledgement may repeat the call, never
// a range of completed work or a visible queue mutation.
func TestCommandCascadeRecovery(t *testing.T) {
	t.Parallel()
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
		restart := testExecutor(t, dir)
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
		seal, done, err := restart.data.StepIndexed(deadline, x.binding, want.Steps, func(b *paged.Batch, c *paged.Cursor) (bool, error) {
			before = *c
			if _, err := x.run(b, c); err != nil {
				return false, err
			}
			return false, interrupted
		})
		if errors.Is(err, interrupted) {
			repeated++
			seal, done, err = restart.data.StepIndexed(deadline, x.binding, want.Steps, func(b *paged.Batch, c *paged.Cursor) (bool, error) {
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
		t.Fatalf("rollbacks %d longest step %s duration %s apply peak %d", repeated, longest, clock.Now().Sub(t0), applyPeak)
	}
	t.Logf("restart boundaries=%d rollbacks=%d simulated elapsed=%s stall=%s longest step including retry=%s apply peak=%d", want.Steps, repeated, clock.Now().Sub(t0), stall, longest, applyPeak)
	final := testExecutor(t, dir)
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
	t.Parallel()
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
			ref := testExecutor(t, t.TempDir())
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
			priority := contract.PriorityRequest{Project: s.Project, Priority: "urgent"}
			var err error
			for _, name := range []string{short, id} {
				_, err = source.q.Reprioritize(ctx, name, priority)
				apply(command.Request{Op: command.Reprioritize, First: name}, priority, err)
				priority.Priority = "normal"
			}
			pause := contract.PauseJobRequest{Reason: "maintenance"}
			_, err = source.q.Pause(ctx, short, pause)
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
				if err != nil || j.Spec.Project != late.Project || j.Spec.SubmissionKey != late.SubmissionKey || j.State != contract.StateCancelled || j.Reason != "cancelled before submission" {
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
	t.Parallel()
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
		if standalone.Dependency == nil || len(standalone.Dependency.Files) != 64 ||
			standalone.Dependency.ReadyAt == nil || !standalone.Dependency.ReadyAt.Equal(standalone.Queued) {
			t.Fatal("standalone did not bind all inputs at submission")
		}
		// Legacy replicated commands predate the optional binding timestamp.
		wantDependency := *standalone.Dependency
		wantDependency.ReadyAt = nil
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
			if !reflect.DeepEqual(got.Dependency, &wantDependency) {
				t.Fatal("selected inputs differ")
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		// The next round uses the same term bootstrap as jobCommand.
		choices := testChoices(replica)
		choices.Arrival = choices.Clock
		receipt, _ = jobCommandAt(t, replica, command.Request{Op: command.Checkin}, workerRound(1), choices)
		got := readWorkerDemand(t, replica, contract.CheckinReply{Demand: receipt.Demand})
		e.q.mu.Lock()
		want := e.q.neededKeys(true)
		e.q.mu.Unlock()
		if !maps.Equal(got, want) {
			t.Fatal("dependency demand differs")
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
			// Compare current binding metadata on both sides at the same clock.
			replica.returned = true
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

func TestAttachNotifyReplay(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	for _, project := range []string{"p", strings.Repeat("p", store.ProjectInlineLimit+1)} {
		source := newEnv(t)
		s := spec("work")
		s.Project = project
		j := source.submit(s)
		must(t, source.q.SetReceiver(ctx, project, "done", contract.Receiver{URL: "https://example.invalid/done"}))
		_, err := source.q.Cancel(ctx, j.ID)
		must(t, err)
		leader, _, _ := migrateCommands(t, source)
		peer := forkProjection(t, leader)
		req := command.Request{Op: command.AttachNotify, First: j.ID}
		body := attachNotifyInput{contract.AttachNotifyRequest{Project: project, Target: "done"}, DefaultFileRetention}
		receipt, facts := jobCommandAt(t, leader, req, body, workerChoices(leader, 2))
		if string(receipt.Result) != fmt.Sprintf("%q", contract.CompletionID(j.ID)) {
			t.Fatalf("attachment receipt: %s", receipt.Result)
		}
		in, raw := captureAdmin(t, req, body)
		replay, _, err := peer.begin(ctx, in, bytes.NewReader(raw), facts, true)
		must(t, err)
		must(t, replay.publish(ctx, in, finishCommand(t, replay)))
		if peer.data.Current() != leader.data.Current() || !reflect.DeepEqual(receipt, replay.receipt) {
			t.Fatal("attachment replay diverged")
		}
		must(t, peer.data.Read(ctx, func(v *paged.View) error {
			restored, err := loadJob(v, j.ID)
			if err != nil {
				return err
			}
			if restored.Notify != "done" {
				t.Fatal("seed restoration lost attachment")
			}
			_, err = store.PagedData(v, store.CompletionDeliveries, j.ID)
			return err
		}))
	}
}

func TestCommandMigratedJobs(t *testing.T) {
	t.Parallel()
	t.Run("archive step budget", func(t *testing.T) {
		ctx := t.Context()
		e := testExecutor(t, t.TempDir())
		commandBase(t, e)
		spec := spec("archive")
		spec.SharedInputs = map[string]contract.SharedInput{"one": {NAS: "archive", Manifest: contract.FileManifest{strings.Repeat("x", 60000): ref(1)}}}
		in, raw := captureAdmin(t, command.Request{Op: command.Submit}, spec)
		x, _, err := e.begin(ctx, in, bytes.NewReader(raw), testChoices(e), false)
		if err != nil {
			t.Fatal(err)
		}
		defer x.request.close()
		run := func(reads int) func(*paged.Batch, *paged.Cursor) (bool, error) {
			return func(b *paged.Batch, c *paged.Cursor) (bool, error) {
				for range reads {
					if err := b.View().Copy(paged.Key{Space: paged.Fence, Owner: 1}, io.Discard); err != nil {
						return false, err
					}
				}
				return store.EditPaged(b, 2, x.facts.Clock, c, func(tx *store.PagedTx) (bool, error) {
					step := jobStep{jobProgress: &jobProgress{SpecRef: 2}, req: x.request, tx: tx, v: b.View()}
					c.Ordinal++
					return false, step.archive()
				})
			}
		}
		if _, _, err := e.data.StepIndexed(ctx, x.binding, 0, run(63)); err != nil {
			t.Fatal(err)
		}
		if _, _, err := e.data.StepIndexed(ctx, x.binding, 0, run(62)); err != nil {
			t.Fatal(err)
		}
		if st := e.data.Stats(); st.StepReads != 63 || st.StepWrites != 1 {
			t.Fatalf("archive accounting: %+v", st)
		}
		if _, _, err := e.data.StepIndexed(ctx, x.binding, 0, run(63)); !errors.Is(err, paged.ErrBusy) || e.data.Current() != x.binding.Base {
			t.Fatalf("archive exceeded the step budget: %v", err)
		}
	})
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
	s.JobPriority = "urgent" // v7 scheduling choice on a keyed r6.77 retry
	receipt, decision := jobCommand(t, e, command.Request{Op: command.Submit}, s)
	op := requestDigest(t, "submit", contract.SubmitRequest{Spec: s})
	if op != decision.Semantic || string(receipt.Result) != fmt.Sprintf("%q", id) {
		t.Fatalf("imported repeat: %s", receipt.Result)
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
	t.Parallel()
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
	t.Parallel()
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
		drainFileRenewals(t, e)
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

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

const commandSourceDB = "command-migration-source.db"

// newCommandSource creates a standalone fixture for tests of the migrated
// projection. It keeps the real seed backup and conversion but does not
// exercise crash recovery of the standalone source.
func newCommandSource(t *testing.T) *env {
	t.Helper()
	return envFromDB(t, filepath.Join(t.TempDir(), commandSourceDB))
}

func init() {
	sqlite.RegisterConnectionHook(func(conn sqlite.ExecQuerierContext, dsn string) error {
		uri, err := url.Parse(dsn)
		if err != nil || filepath.Base(uri.Path) != commandSourceDB || uri.Query().Get("mode") != "rwc" {
			return nil
		}
		// The standalone source commits to a disposable file.
		// It still runs the real seed backup, conversion, and reopen paths.
		ctx := context.Background()
		rows, err := conn.QueryContext(ctx, "PRAGMA journal_mode=MEMORY", nil)
		if err != nil {
			return err
		}
		var mode [1]driver.Value
		if err := errors.Join(rows.Next(mode[:]), rows.Close()); err != nil {
			return err
		}
		if mode[0] != "memory" {
			return fmt.Errorf("command migration source journal is %v, want memory", mode[0])
		}
		_, err = conn.ExecContext(ctx, "PRAGMA synchronous=OFF", nil)
		return err
	})
}

// TestCommandDifferential runs the same operation on both sides of a real
// migration. Compare the complete multiset of retained changes: even an
// unexpected renewal of a file owned by another job is a difference.
func TestCommandDifferential(t *testing.T) {
	t.Parallel()
	const overStep = 65 * paged.PageSize
	big := strings.Repeat("x", overStep)
	pageText := big[:paged.PageSize+1]
	type trial struct {
		generate    func() trial
		reject      bool
		verify      func()
		prepare     func(*executor) string
		follow      []trial
		req         command.Request
		body        any
		event       command.Event
		eventSource *command.Event
		method      string
		canonical   any
		apply       func(command.Facts) (any, error)
	}
	cancelTrial := func(e *env, id string) trial {
		short := id[:8]
		return trial{req: command.Request{Op: command.Cancel, First: short}, method: "cancel", canonical: short, apply: func(command.Facts) (any, error) { return e.q.Cancel(e.ctx, short) }}
	}
	run := func(name string, seed func(*testing.T, *env) trial) {
		t.Run(name, func(t *testing.T) {
			ctx := t.Context()
			source := newCommandSource(t)
			// Only explicit Tick calls in the fixture can plan. Otherwise
			// a background grant can overwrite a seeded dependency between
			// its durable write and the matching in-memory installation.
			source.q.mu.Lock()
			source.q.planning = true
			// The migrated executor replays legacy commands. Generate the
			// reference writes with the same version of the decision rules.
			source.q.legacyPlacement = true
			source.q.mu.Unlock()
			tc := seed(t, source)
			engine, journal, _ := migrateCommands(t, source)
			if err := journal.Close(); err != nil {
				t.Fatal(err)
			}
			if tc.prepare != nil {
				tc = cancelTrial(source, tc.prepare(engine))
			}
			source.clock.Advance(time.Hour)
			base := engine.data.Current()
			next := base.Position
			next.Index++
			var after paged.Key
			if err := engine.data.Update(ctx, base, next, func(b *paged.Batch) error {
				last, err := b.View().Last(paged.Column, store.AfterRow("changes", 0).Owner)
				if err != nil && err != io.EOF {
					return err
				}
				if err == nil {
					after = store.AfterRow("changes", store.RowNumber(last.Key))
				}
				return putJSON(b, paged.Key{Space: paged.Fence, Owner: 1}, command.Epoch{Number: 1, RetryThrough: 1 << 62})
			}); err != nil {
				t.Fatal(err)
			}
			for i, tc := range append([]trial{tc}, tc.follow...) {
				if tc.generate != nil {
					tc = tc.generate()
				}
				base = engine.data.Current()
				standaloneSeq := source.q.db.Seq()
				t.Logf("transition %d %s", i, tc.method)
				var in command.Input
				var wire []byte
				if tc.eventSource != nil {
					tc.event = *tc.eventSource
				}
				if tc.event.Op != 0 {
					var err error
					in, err = tc.event.Input()
					if err != nil {
						t.Fatal(err)
					}
					tc.canonical = tc.event
				} else if tc.req.Op == command.Checkin {
					in, wire = captureAdmin(t, tc.req, tc.body)
					tc.req.RetryID = checkinPrefix + tc.body.(contract.Checkin).Machine
				} else {
					if tc.req.Op == command.Resume {
						request := tc.body.(contract.ResumeJobRequest)
						must(t, engine.data.Read(ctx, func(v *paged.View) error {
							id, err := resolveJob(v, tc.req.First)
							if err != nil {
								return err
							}
							input, _, err := readResumeInput(v, id, request)
							if input.JobDigest != [32]byte{} {
								tc.req.First, tc.body = id, input
								tc.canonical = struct {
									ID      string
									Request contract.ResumeJobRequest
								}{id, request}
							}
							return err
						}))
					}
					tc.req.Epoch = 1
					if tc.req.RetryID == "" {
						tc.req.RetryID = fmt.Sprintf("request-%d", i)
					}
					in, wire = captureAdmin(t, tc.req, tc.body)
				}
				f := testChoices(engine)
				f.Clock = source.clock.Now().UnixNano()
				if tc.req.Op == command.Checkin {
					f.Arrival = f.Clock
				}
				wanted, err := tc.apply(f)
				if tc.reject {
					var want *contract.APIError
					if !errors.As(err, &want) {
						t.Fatalf("expected standalone rejection, got %v", err)
					}
					x, _, err := engine.begin(ctx, in, bytes.NewReader(wire), f, false)
					for err == nil {
						var done bool
						_, done, err = x.step(ctx)
						if done {
							t.Fatal("rejected command sealed successfully")
						}
					}
					var got *contract.APIError
					if !errors.As(err, &got) || !reflect.DeepEqual(got, want) || engine.data.Current() != base || source.q.db.Seq() != standaloneSeq {
						t.Fatalf("rejection %v want %v, or visible change", err, want)
					}
					source.clock.Advance(time.Second)
					continue
				}
				if err != nil {
					t.Fatalf("standalone: %v", err)
				}
				commits, err := source.q.db.Changes(standaloneSeq, 2)
				if err != nil || len(commits) > 1 {
					t.Fatalf("standalone history %d: %v", len(commits), err)
				}
				type effect struct {
					key    string
					digest [32]byte
				}
				// It also renews a finished piece's shared inputs at once. The
				// plain queue leaves them to the piece's live parent.
				parentHolds := map[string]bool{}
				for _, j := range source.q.jobs {
					if len(j.Children) > 0 {
						for _, f := range stored(j.Spec) {
							parentHolds[f.SHA256] = true
						}
					}
				}
				want := map[effect]int{}
				changeKey := func(table, id, op string) string { return table + "/" + id + "/" + op }
				for _, commit := range commits {
					for _, ch := range commit.Changes {
						data := ch.Data
						if ch.Table == store.Receivers {
							var receiver contract.Receiver
							if err := json.Unmarshal(data, &receiver); err != nil || len(receiver.Registration) != 16 {
								t.Fatal("missing standalone registration")
							}
							receiver.Registration = derivedID(f.Seed, "receiver", 0)
							data, _ = json.Marshal(receiver)
						}
						if ch.Table == store.Jobs && ch.Op == "put" {
							// The paged engine gives each job its own copy of the
							// inputs it shares.
							must(t, source.q.db.Read(func(tx *store.Tx) error {
								j, err := tx.DecodeJob(data)
								if err != nil || j.Inputs == "" {
									return err
								}
								j.Inputs = ""
								data, err = json.Marshal(j)
								return err
							}))
						}
						want[effect{changeKey(ch.Table, ch.ID, ch.Op), sha256.Sum256(data)}]++
					}
				}
				// The plain queue renews files without logging a change for each.
				must(t, source.q.db.Read(func(tx *store.Tx) error {
					return tx.Scan(store.Files, "seen=?", []any{f.Clock}, func(id string, data []byte) error {
						want[effect{changeKey(store.Files, id, "put"), sha256.Sum256(data)}] = 1
						return nil
					})
				}))
				x, _, err := engine.begin(ctx, in, bytes.NewReader(wire), f, false)
				if err != nil {
					t.Fatal(err)
				}
				result, err := x.finishPrivate(ctx)
				if err != nil {
					t.Fatal(err)
				}
				if engine.data.Current() != base {
					t.Fatal("private steps became visible")
				}
				checkDecision(t, in, wire, result)
				if err := x.publish(ctx, in, result); err != nil {
					t.Fatal(err)
				}
				reply := []byte("null")
				if wanted != nil {
					reply, err = json.Marshal(wanted)
					if err != nil {
						t.Fatal(err)
					}
				}
				op := requestDigest(t, tc.method, tc.canonical)
				if tc.req.Op == command.SetSetting {
					op = sha256.Sum256(append([]byte(fmt.Sprintf("setting/%d/%s", len(tc.req.First), tc.req.First)), wire[len(tc.req.First)+len(tc.req.RetryID):]...))
				}
				if result.Semantic != op || !bytes.Equal(reply, x.receipt.Result) {
					t.Fatalf("standalone result %.200s got %.200s, semantic %x want %x", reply, x.receipt.Result, result.Semantic, op)
				}
				if in.Epoch != 0 || in.Op == command.Checkin {
					_, prior, err := engine.begin(ctx, in, bytes.NewReader(wire), testChoices(engine), false)
					if err != nil || prior == nil || !reflect.DeepEqual(x.receipt, *prior) {
						t.Fatalf("receipt replay: %v", err)
					}
				}
				// The standalone executor renews files synchronously. Compare the
				// same effects after the member completes its durable handoff.
				drainFileRenewals(t, engine)
				err = engine.data.Read(ctx, func(v *paged.View) error {
					var receipt decisionReceipt
					if err := readJSON(v, x.key, &receipt); err != nil {
						return err
					}
					if receipt.Sequence != base.Sequence+1 || receipt.Canonicalizer != 1 || receipt.Semantic != op || string(receipt.ID) != tc.req.RetryID || !bytes.Equal(receipt.Result, reply) {
						t.Fatal("stored receipt differs")
					}
					for {
						n, more, err := store.NextRow(v, "changes", after)
						if err != nil {
							return err
						}
						if !more {
							break
						}
						after = store.AfterRow("changes", n)
						var cells [4]bytes.Buffer
						for i, col := range []string{"tbl", "id", "op", "data"} {
							if err := store.CopyColumn(v, "changes", n, col, &cells[i]); err != nil {
								return err
							}
						}
						table, id, action := cells[0].String(), cells[1].String(), cells[2].String()
						data := cells[3].Bytes()
						if action == "delete" {
							if ok, err := store.PagedGet(v, table, id, io.Discard); ok || err != nil {
								t.Fatalf("delete %s: %v", table, err)
							}
						}
						if action == "put" {
							var live bytes.Buffer
							ok, err := store.PagedGet(v, table, id, &live)
							if err != nil || !ok || !bytes.Equal(live.Bytes(), data) {
								t.Fatalf("retained %s/%s differs from live: %v", table, id, err)
							}
						}
						switch table {
						case store.Observations:
							data, err = loadObservation(v, data)
							if err != nil {
								return err
							}
						case store.Attempts:
							data, err = loadAttempt(v, data)
							if err != nil {
								return err
							}
						case store.Ledger:
							data, err = loadLedger(v, data)
							if err != nil {
								return err
							}
						case store.Jobs:
							j, err := loadJob(v, id)
							if err != nil {
								return err
							}
							if err := j.streamFiles(v, func(name string, f contract.FileRef) error {
								if j.Spec.Files == nil {
									j.Spec.Files = contract.FileManifest{}
								}
								j.Spec.Files[name] = f
								return nil
							}); err != nil {
								return err
							}
							data, err = json.Marshal(j.Job)
							if err != nil {
								return err
							}
						}
						key := changeKey(table, id, action)
						entry := effect{key, sha256.Sum256(data)}
						if want[entry] == 0 && table == store.Files && action == "put" && parentHolds[id] {
							continue
						} else if want[entry] == 0 {
							t.Errorf("unexpected %.100s (%.240s)", key, data)
						} else if want[entry] == 1 {
							delete(want, entry)
						} else {
							want[entry]--
						}
					}
					if len(want) != 0 {
						t.Errorf("missing %d retained writes", len(want))
					}
					return nil
				})
				if err != nil {
					t.Fatal(err)
				}
				if tc.verify != nil {
					tc.verify()
				}
				source.clock.Advance(time.Second)
			}
			if err := engine.data.Read(ctx, func(v *paged.View) error { return v.Verify() }); err != nil {
				t.Fatal(err)
			}
			checkPools(t, engine)
		})
	}
	run("expired siblings", func(t *testing.T, e *env) trial {
		// Keep each field within one page and both sets over a full step.
		const pieces = 80
		s := spec("split")
		s.FanOut = &contract.FanOut{}
		for i := range pieces {
			s.FanOut.Pieces = append(s.FanOut.Pieces, contract.FanOutPiece{Key: fmt.Sprintf("piece%03d", i), Args: []string{big[:overStep/pieces+1]}})
		}
		p := e.submit(s)
		last := p.FanOut.Children[pieces-1]
		e.q.mu.Lock()
		err := e.q.tx(func(w *txn) error {
			for _, id := range p.FanOut.Children[:pieces-1] {
				child := w.job(id)
				child.LastHold = &contract.Hold{Code: "waiting", Reason: "waiting for room", Detail: big[:overStep/(pieces-1)+1]}
				e.q.finish(w, child, contract.StateFailed, "expired", "start deadline expired")
			}
			e.q.pause(w, w.job(last), contract.JobPause{Reason: "pause"})
			return nil
		})
		e.q.mu.Unlock()
		if err != nil {
			t.Fatal(err)
		}
		return cancelTrial(e, last)
	})
	run("yield reason unrelated", func(t *testing.T, e *env) trial {
		id := e.submit(spec("yield")).ID
		if err := e.q.write(func(tx *store.Tx) error {
			j, err := tx.Job(id)
			if err != nil {
				return err
			}
			j.State, j.Pause, j.Reason = contract.StatePaused, &contract.JobPause{Reason: big}, big
			return tx.PutJob(j)
		}); err != nil {
			t.Fatal(err)
		}
		return cancelTrial(e, e.submit(spec("other")).ID)
	})
	run("nested keyed retries", func(t *testing.T, e *env) trial {
		list := contract.FileManifest{}
		// Preserve a manifest larger than one command step, with
		// fewer rows for the seed converter and the retry fingerprint.
		const entries = 512
		prefix := strings.Repeat("segment/", overStep/entries/len("segment/")+1)
		for i := range entries {
			list[fmt.Sprintf("%s%06d", prefix, i)] = ref(i + 1)
		}
		e.q.cfg.LegacyFingerprint = author.LegacyFingerprint
		retry := func(key string, legacy bool) trial {
			s := spec("archive")
			s.SubmissionKey = key
			s.SharedInputs = map[string]contract.SharedInput{"one": {NAS: "archive", Manifest: list}}
			j := e.submit(s)
			if legacy {
				sub := store.Submission{Project: s.Project, Key: s.SubmissionKey, Legacy: author.LegacyFingerprint(s), Job: j.ID}
				must(t, e.q.write(func(tx *store.Tx) error { return tx.PutSubmission(&sub) }))
			}
			r := contract.SubmitRequest{Spec: s}
			return trial{req: command.Request{Op: command.Submit}, body: s, method: "submit", canonical: r, apply: func(command.Facts) (any, error) {
				got, err := e.q.Submit(e.ctx, r)
				if err == nil && got.ID != j.ID {
					t.Fatalf("keyed retry of %q returned %q, want %q", key, got.ID, j.ID)
				}
				return got.ID, err
			}}
		}
		modern := retry("archive-modern", false)
		modern.follow = []trial{retry("archive-legacy", true)}
		return modern
	})
	// Grow sets as well as individual values. Each member itself spans a
	// page, and traversing the set takes more than a full command step.
	keys := make([]string, 65)
	for i := range keys {
		keys[i] = fmt.Sprintf("%04d-%s", i, big[:paged.PageSize])
	}
	files := func(names []string) contract.FileManifest {
		out := contract.FileManifest{}
		for i, k := range names {
			out[k] = ref(i + 1)
		}
		return out
	}
	seedJob := func(t *testing.T, e *env, j store.Job) {
		must(t, e.q.write(func(tx *store.Tx) error { return tx.PutJob(&j) }))
		e.q.mu.Lock()
		if j.State.Terminal() {
			delete(e.q.jobs, j.ID)
		} else {
			e.q.jobs[j.ID] = &j
		}
		e.q.mu.Unlock()
	}
	admit := func(t *testing.T, e *env, r contract.SubmitRequest, f command.Facts) (any, error) {
		a := foldSubmission(r)
		must(t, e.q.prepareSubmission(e.ctx, a))
		for i, j := range a.jobs {
			j.ID = derivedID(f.Seed, "job", uint64(i))
			if i != 0 {
				j.Parent = a.jobs[0].ID
				a.jobs[0].Children[i-1] = j.ID
			}
		}
		rows, err := e.q.local().producerRows(a.spec.After)
		must(t, err)
		e.q.mu.Lock()
		j, err := e.q.local().admit(a, rows)
		e.q.mu.Unlock()
		if err != nil {
			return nil, err
		}
		return j.ID, nil
	}
	pauseTrial := func(e *env, id string, r contract.PauseJobRequest) trial {
		short := id[:8]
		return trial{req: command.Request{Op: command.Pause, First: short}, body: r, method: "pause", canonical: struct {
			ID      string
			Request contract.PauseJobRequest
		}{short, r}, apply: func(command.Facts) (any, error) { got, err := e.q.Pause(e.ctx, short, r); return got.ID, err }}
	}
	resumeTrial := func(e *env, id string, r contract.ResumeJobRequest) trial {
		short := id[:8]
		return trial{req: command.Request{Op: command.Resume, First: short}, body: r, method: "resume", canonical: struct {
			ID      string
			Request contract.ResumeJobRequest
		}{short, r}, apply: func(command.Facts) (any, error) { got, err := e.q.Resume(e.ctx, short, r); return got.ID, err }}
	}
	split := func(name string) contract.Spec {
		s := spec(name)
		s.FanOut = &contract.FanOut{Pieces: []contract.FanOutPiece{{Key: "a"}, {Key: "b"}}}
		s.Outputs = map[string]string{"out": "result"}
		return s
	}
	submitTrial := func(t *testing.T, e *env, s contract.Spec) trial {
		r := contract.SubmitRequest{Spec: s}
		return trial{req: command.Request{Op: command.Submit}, body: s, method: "submit", canonical: r, apply: func(f command.Facts) (any, error) {
			return admit(t, e, r, f)
		}}
	}
	run("oversized job priority", func(t *testing.T, e *env) trial {
		s := spec("priority")
		s.JobPriority, s.Preemptible = "low", true
		id := e.submit(s).ID
		priority := contract.PriorityRequest{Project: s.Project, Priority: "urgent"}
		_, err := e.q.Reprioritize(e.ctx, id, priority)
		must(t, err)

		// Exceed a control page while staying within the request decoder's
		// budget so both commands reach priority validation.
		s.JobPriority = big[:paged.PageSize+1]
		priority.Priority = s.JobPriority
		r := contract.SubmitRequest{Spec: s}
		check := func(err error) (any, error) {
			t.Helper()
			if code(err) != "job_priority_invalid" {
				t.Fatalf("expected invalid job priority, got %v", err)
			}
			return nil, err
		}
		return trial{
			req: command.Request{Op: command.Submit}, body: s, method: "submit", reject: true,
			apply: func(command.Facts) (any, error) {
				_, err := e.q.Submit(e.ctx, r)
				return check(err)
			},
			follow: []trial{{
				req: command.Request{Op: command.Reprioritize, First: id}, body: priority, method: "reprioritize", reject: true,
				apply: func(command.Facts) (any, error) {
					_, err := e.q.Reprioritize(e.ctx, id, priority)
					return check(err)
				},
			}, cancelTrial(e, id)},
		}
	})
	run("invalid dependency mappings", func(t *testing.T, e *env) trial {
		p := e.submit(split("produce"))
		s := spec("consume")
		outputs := map[string]string{"a": "missing-z", "y": "missing-a", "z": "missing-z"}
		for i := range 8 {
			outputs[fmt.Sprintf("valid%d", i)] = "out"
		}
		s.After = &contract.PieceDependency{Job: p.ID, Piece: "a", Outputs: outputs}
		rejected := submitTrial(t, e, s)
		rejected.reject = true
		return rejected
	})
	for _, migrated := range []bool{true, false} {
		run(fmt.Sprintf("chained fanouts migrated=%t", migrated), func(t *testing.T, e *env) trial {
			p := e.submit(split("produce"))
			s := split("consume")
			s.After = &contract.PieceDependency{Job: p.ID, Outputs: map[string]string{"in": "a/out"}}
			var downstream string
			cancel := cancelTrial(e, p.ID)
			cancel.verify = func() {
				pieces := e.stored(downstream).Children
				if len(pieces) != 2 {
					t.Fatalf("dependent pieces: %v", pieces)
				}
				for _, id := range pieces {
					if j := e.stored(id); j.Diagnostic != "upstream_cancelled" || j.State != contract.StateCancelled {
						t.Fatalf("lost cancellation of %s: %s %s", id, j.State, j.Diagnostic)
					}
				}
			}
			if migrated {
				downstream = e.submit(s).ID
				return cancel
			}
			submit := submitTrial(t, e, s)
			apply := submit.apply
			submit.apply = func(f command.Facts) (any, error) {
				downstream = derivedID(f.Seed, "job", 0)
				return apply(f)
			}
			submit.follow = []trial{cancel}
			return submit
		})
		run(fmt.Sprintf("repeated yield migrated=%t", migrated), func(t *testing.T, e *env) trial {
			id := e.submit(spec("working")).ID
			ref := e.start("worker", "session")
			r := contract.PauseJobRequest{Reason: "first", Yield: true, ConfirmRestart: true, Project: "p", IfAttempt: &ref.Attempt}
			last := r
			last.Reason = "replacement"
			retry := pauseTrial(e, id, last)
			retry.verify = func() {
				if j := e.stored(id); j.Pause == nil || j.Pause.Reason != last.Reason || j.PauseRevision != 2 {
					t.Fatal("yield failed to replace the prior pause")
				}
			}
			if migrated {
				_, err := e.q.Pause(e.ctx, id, r)
				must(t, err)
				return retry
			}
			r.Reason = big
			first := pauseTrial(e, id, r)
			first.follow = []trial{retry}
			return first
		})
	}
	run("unsent producer with dependent pieces", func(t *testing.T, e *env) trial {
		producer := spec("produce")
		producer.Outputs = map[string]string{"out": "result"}
		id := e.submit(producer).ID
		next := split("consume")
		next.After = &contract.PieceDependency{Job: id, Outputs: map[string]string{"in": "out"}}
		dependent := e.submit(next)
		e.checkin("worker", "session")
		e.tick()
		e.q.mu.Lock()
		grant := e.q.attempts[store.AttemptID(contract.AttemptRef{Job: id, Attempt: 1})]
		e.q.mu.Unlock()
		if grant == nil || !grant.Unsent {
			t.Fatal("expected an unsent grant")
		}
		cancel := cancelTrial(e, id)
		cancel.verify = func() {
			for _, piece := range dependent.FanOut.Children {
				if j := e.stored(piece); j.Diagnostic != "upstream_cancelled" {
					t.Fatalf("lost upstream cancellation on %s", piece)
				}
			}
		}
		return cancel
	})
	run("repeat piece through parent", func(t *testing.T, e *env) trial {
		p := e.submit(split("produce"))
		r := e.start("worker", "session")
		first := cancelTrial(e, r.Job)
		revision := e.stored(r.Job).Revision
		parent := cancelTrial(e, p.ID)
		parent.verify = func() {
			if j := e.stored(r.Job); j.Revision != revision+2 || j.State != contract.StateStopping {
				t.Fatalf("piece state %s revision %d, expected stopping revision %d", j.State, j.Revision, revision+2)
			}
		}
		first.follow = []trial{parent, cancelTrial(e, r.Job), parent}
		return first
	})
	run("expired pieces share usage", func(t *testing.T, e *env) trial {
		p := e.submit(split("produce"))
		for i := range 2 {
			r := e.start(fmt.Sprintf("worker%d", i), "session")
			e.clock.Advance(time.Minute)
			e.q.mu.Lock()
			err := e.q.tx(func(w *txn) error {
				w.attempt(store.AttemptID(r)).ExpiredAt = tptr(w.now)
				return nil
			})
			e.q.mu.Unlock()
			must(t, err)
		}
		return cancelTrial(e, p.ID)
	})
	// Each step chooses from the live graph left by the last command.
	// New submissions can depend on a producer that has already settled.
	// Repeated requests use a fresh receipt identity to exercise the walk.
	for _, seed := range []uint64{5, 40, 80, 1176, 3226, 3246} {
		run(fmt.Sprintf("interleaved-%d", seed), func(t *testing.T, e *env) trial {
			rng := prng.New(prng.NewPCG(seed, 1))
			p := e.submit(split("producer"))
			running := []contract.AttemptRef{e.start("one", "session"), e.start("two", "session")}
			roots := []string{p.ID}
			ids := append([]string{p.ID}, p.FanOut.Children...)
			add := func(id string) {
				children := e.stored(id).Children
				if len(children) != 0 {
					roots = append(roots, id)
				}
				ids = append(ids, id)
				ids = append(ids, children...)
			}
			consumer := split("dependent")
			consumer.After = &contract.PieceDependency{Job: p.ID, Outputs: map[string]string{"in": "a/out"}}
			add(e.submit(consumer).ID)
			pick := func(options []string) string { return options[rng.IntN(len(options))] }
			yield := func(r contract.AttemptRef, reason string) trial {
				return pauseTrial(e, r.Job, contract.PauseJobRequest{Project: "p", IfAttempt: &r.Attempt, Yield: true, ConfirmRestart: true, Reason: reason})
			}
			release := func(r contract.AttemptRef) trial {
				c := workerRound(1)
				e.q.mu.Lock()
				a := e.q.attempts[store.AttemptID(r)]
				c.Machine, c.Session = a.Machine, a.Session
				e.q.mu.Unlock()
				c.Ledger = "ledger-" + c.Machine
				c.Sample.At = e.clock.Now()
				c.Attempts = []contract.AttemptReport{{Ref: r, Phase: contract.PhaseReleased}}
				return trial{req: command.Request{Op: command.Checkin}, body: c, canonical: []any{c.Machine, c.Session, c.Ledger, c.Round}, method: "checkin", apply: func(command.Facts) (any, error) {
					reply, err := e.q.Checkin(e.ctx, c)
					return checkinReceipt{Ledger: c.Ledger, ReleaseAcks: reply.ReleaseAcks, DeletionAcks: reply.DeletionAcks}, err
				}}
			}
			submit := func() trial {
				s := split("layer")
				if rng.IntN(4) != 0 {
					s.After = &contract.PieceDependency{Job: pick(roots), Outputs: map[string]string{"in": "a/out"}}
					if rng.IntN(2) == 0 {
						s.FanOut = nil
						s.After.Piece = "b"
						s.After.Outputs["in"] = "out"
					}
				}
				next := submitTrial(t, e, s)
				apply := next.apply
				next.apply = func(f command.Facts) (any, error) {
					result, err := apply(f)
					if err == nil {
						add(result.(string))
					}
					return result, err
				}
				return next
			}
			step := 0
			var repeat trial
			generate := func() trial {
				step++
				var queued, paused []string
				var active, stopped []contract.AttemptRef
				for _, id := range ids {
					j := e.stored(id)
					if j.CancelledAt == nil && j.State == contract.StateQueued {
						queued = append(queued, id)
					}
					if j.State == contract.StatePaused && j.Pause != nil && j.Pause.Parent == "" && j.CancelledAt == nil {
						paused = append(paused, id)
					}
				}
				for _, ref := range running {
					j := e.stored(ref.Job)
					if j.State == contract.StateStopping {
						stopped = append(stopped, ref)
					}
					if (j.State == contract.StateRunning || j.State == contract.StateStopping) && j.CancelledAt == nil {
						active = append(active, ref)
					}
				}
				switch {
				case step == 1:
					return yield(running[0], big)
				case step == 2:
					return yield(running[0], "again")
				case step == 3:
					repeat = pauseTrial(e, pick(queued), contract.PauseJobRequest{Reason: "hold"})
					return repeat
				case step == 4 || step == 6:
					repeat.reject = true
					return repeat
				case step == 5:
					id := pick(paused)
					repeat = resumeTrial(e, id, contract.ResumeJobRequest{IfRevision: e.stored(id).PauseRevision})
					return repeat
				case step >= 19 && len(stopped) > 0:
					return release(stopped[0])
				case step >= 19 && len(active) > 0:
					return cancelTrial(e, active[0].Job)
				case step >= 23:
					return cancelTrial(e, p.ID)
				}
				choices := []func() trial{submit, func() trial { return cancelTrial(e, pick(ids)) }}
				if len(queued) > 0 {
					choices = append(choices, func() trial {
						return pauseTrial(e, pick(queued), contract.PauseJobRequest{Reason: fmt.Sprintf("hold %d", step)})
					})
				}
				if len(paused) > 0 {
					choices = append(choices, func() trial {
						id := pick(paused)
						return resumeTrial(e, id, contract.ResumeJobRequest{IfRevision: e.stored(id).PauseRevision})
					})
				}
				if len(active) > 0 {
					choices = append(choices, func() trial { return yield(active[rng.IntN(len(active))], fmt.Sprintf("yield %d", step)) })
				}
				if len(stopped) > 0 {
					choices = append(choices, func() trial { return release(stopped[rng.IntN(len(stopped))]) })
				}
				return choices[rng.IntN(len(choices))]()
			}
			first := trial{generate: generate}
			for range 23 {
				first.follow = append(first.follow, trial{generate: generate})
			}
			return first
		})
	}
	for _, scenario := range []string{"live", "restart", "failed parent"} {
		run("reopen piece "+scenario, func(t *testing.T, e *env) trial {
			p := e.submit(split("split"))
			first, sibling := p.FanOut.Children[0], p.FanOut.Children[1]
			e.q.mu.Lock()
			err := e.q.tx(func(w *txn) error {
				child := w.job(first)
				child.Checkpoint = &store.Checkpoint{Marker: ref(5)}
				e.q.finish(w, child, contract.StateFailed, "infrastructure_retries_exhausted", "lost worker")
				if scenario == "failed parent" {
					e.q.finish(w, w.job(sibling), contract.StateFailed, "command_failed", "failed")
				}
				return nil
			})
			e.q.mu.Unlock()
			must(t, err)
			resume := resumeTrial(e, first, contract.ResumeJobRequest{})
			if scenario == "failed parent" {
				resume.follow = []trial{cancelTrial(e, first)}
				return resume
			}
			resume.verify = func() {
				if scenario == "restart" {
					e.reopen()
				}
				if got := e.job(p.ID).Reason; got != "0/2 pieces accepted, 2 queued" {
					t.Fatalf("tally after reopen: %s", got)
				}
			}
			settle := cancelTrial(e, sibling)
			settle.verify = func() {
				if child, parent := e.job(first), e.job(p.ID); child.State != contract.StateQueued || parent.State.Terminal() {
					t.Fatalf("after sibling settled: reopened piece %s, parent %s", child.State, parent.State)
				}
			}
			finish := cancelTrial(e, first)
			finish.verify = func() {
				if got := e.job(p.ID); got.Reason != "2/2 pieces failed: a, b" {
					t.Fatalf("stale failure report: %s", got.Reason)
				}
			}
			resume.follow = []trial{settle, finish}
			return resume
		})
	}
	run("reopen under parent hold", func(t *testing.T, e *env) trial {
		s := spec("split")
		s.FanOut = &contract.FanOut{Pieces: []contract.FanOutPiece{{Key: "a"}, {Key: "b"}}}
		p := e.submit(s)
		_, err := e.q.Pause(e.ctx, p.ID, contract.PauseJobRequest{Reason: big})
		must(t, err)
		child := e.stored(p.FanOut.Children[0])
		child.State, child.FinishedAt = contract.StateFailed, tptr(e.clock.Now())
		child.Diagnostic, child.Reason = "infrastructure_retries_exhausted", big
		child.Pause, child.PausedAt = nil, nil
		child.Checkpoint = &store.Checkpoint{Marker: ref(5)}
		seedJob(t, e, child)
		return resumeTrial(e, child.ID, contract.ResumeJobRequest{IfRevision: child.PauseRevision})
	})
	for _, fresh := range []bool{true, false} {
		run(fmt.Sprintf("build wait fresh=%t", fresh), func(t *testing.T, e *env) trial {
			s := spec("build")
			s.Class = "production"
			j := e.stored(e.submit(s).ID)
			j.StartWait = tptr(e.clock.Now())
			j.StartBuildWait = &store.BuildWait{Machine: "builder", Receipt: "build"}
			p := &store.Preparation{ID: "build", Key: "recipe", ProgressUntil: e.clock.Now().Add(15 * time.Minute)}
			if !fresh {
				p.ID = "replacement"
			}
			m := store.Machine{ID: "builder", Preparation: p}
			must(t, e.q.write(func(tx *store.Tx) error { return tx.PutMachine(&m) }))
			e.q.mu.Lock()
			e.q.machines[m.ID] = &machine{rec: m}
			e.q.mu.Unlock()
			seedJob(t, e, j)
			return pauseTrial(e, j.ID, contract.PauseJobRequest{Reason: "manual"})
		})
	}
	for _, yield := range []bool{true, false} {
		run(fmt.Sprintf("active family yield=%t", yield), func(t *testing.T, e *env) trial {
			s := spec("work")
			if !yield {
				s.FanOut = &contract.FanOut{Pieces: []contract.FanOutPiece{{Key: "a"}, {Key: "b"}}}
			}
			job := e.submit(s)
			r := e.start("worker", "session")
			if !yield {
				return cancelTrial(e, job.ID)
			}
			id := store.AttemptID(r)
			e.q.mu.Lock()
			a := *e.q.attempts[id]
			a.Unsent, a.StartedAt = true, nil
			e.q.attempts[id] = &a
			e.q.mu.Unlock()
			must(t, e.q.write(func(tx *store.Tx) error { return tx.PutAttempt(&a) }))
			return pauseTrial(e, job.ID, contract.PauseJobRequest{Project: s.Project, Reason: big, Yield: true, ConfirmRestart: true, IfAttempt: &r.Attempt})
		})
	}
	run("long receipt across pause and resume", func(t *testing.T, e *env) trial {
		j := e.submit(spec("test"))
		pause := pauseTrial(e, j.ID, contract.PauseJobRequest{Reason: big + " <&>👋\n"})
		pause.req.RetryID = big[:31*paged.PageSize]
		pause.follow = []trial{resumeTrial(e, j.ID, contract.ResumeJobRequest{IfRevision: 1})}
		return pause
	})
	run("long registration and receipt", func(t *testing.T, e *env) trial {
		name := big[:16*paged.PageSize]
		r := contract.Receiver{URL: "https://example.invalid/" + big[:31*paged.PageSize]}
		must(t, e.q.SetReceiver(e.ctx, "p", name, r))
		return trial{req: command.Request{Op: command.SetReceiver, First: "p", Second: name, RetryID: big[:15*paged.PageSize]},
			body: r, method: "receiver", canonical: struct {
				Key      string
				Receiver contract.Receiver
			}{"p/" + name, r},
			apply: func(command.Facts) (any, error) { return nil, e.q.SetReceiver(e.ctx, "p", name, r) }}
	})
	run("long policy replacement and receipt", func(t *testing.T, e *env) trial {
		old, err := e.q.SetPolicy(e.ctx, []byte(DefaultPolicy+"\n#"+big), e.q.policyDoc.Revision)
		must(t, err)
		doc := contract.PolicyUpdate{YAML: DefaultPolicy + "\n#" + big[:31*paged.PageSize], ExpectedRevision: &old.Revision}
		return trial{req: command.Request{Op: command.SetPolicy, RetryID: big[:31*paged.PageSize]},
			body: doc, method: "policy", canonical: doc, apply: func(command.Facts) (any, error) {
				_, err := e.q.SetPolicy(e.ctx, []byte(doc.YAML), old.Revision)
				return e.q.policyDoc, err
			}}
	})
	// Compare a keyed retry and a fresh admission against the same migrated receiver.
	for _, pages := range []int{17, 24, 31} {
		run(fmt.Sprintf("aggregate pages=%d", pages), func(t *testing.T, e *env) trial {
			s := spec("submit")
			s.Project, s.SubmissionKey = big[:pages*paged.PageSize], "retry"
			r := contract.SubmitRequest{Spec: s, NotifyTarget: big[:pages*paged.PageSize]}
			must(t, e.q.SetReceiver(e.ctx, s.Project, r.NotifyTarget, contract.Receiver{URL: "https://example.invalid/" + big}))
			existing, err := e.q.Submit(e.ctx, r)
			must(t, err)
			request := func(req contract.SubmitRequest, apply func(command.Facts) (any, error)) trial {
				return trial{req: command.Request{Op: command.SubmitNotify, First: req.NotifyTarget},
					body: req.Spec, method: "submit", canonical: req, apply: apply}
			}
			retry := request(r, func(command.Facts) (any, error) {
				j, err := e.q.Submit(e.ctx, r)
				if err == nil && j.ID != existing.ID {
					t.Fatalf("aggregate retry returned %q, want %q", j.ID, existing.ID)
				}
				return j.ID, err
			})
			fresh := r
			fresh.Spec.SubmissionKey = "fresh"
			retry.follow = []trial{request(fresh, func(f command.Facts) (any, error) { return admit(t, e, fresh, f) })}
			return retry
		})
	}
	for _, migrated := range []bool{false, true} {
		run(fmt.Sprintf("effective overlay migrated=%t", migrated), func(t *testing.T, e *env) trial {
			s := spec("piece")
			s.SubmissionKey = "split"
			s.FanOut = &contract.FanOut{Pieces: []contract.FanOutPiece{{Key: "a"}, {Key: "b"}}}
			s.Files = contract.FileManifest{"same": ref(1), "other": ref(2), piecePrefix + "a/same": ref(3), piecePrefix + "b/same": ref(4)}
			s.SharedInputs = map[string]contract.SharedInput{"uploaded": {SHA256: ref(5).SHA256, SizeBytes: ref(5).SizeBytes}}
			e.blobs.add(refs(stored(s))...)
			if migrated {
				return cancelTrial(e, e.submit(s).FanOut.Children[0])
			}
			return trial{prepare: func(engine *executor) string {
				f := testChoices(engine)
				f.Clock = e.clock.Now().UnixNano()
				_, err := admit(t, e, contract.SubmitRequest{Spec: s}, f)
				must(t, err)
				in, wire := captureAdmin(t, command.Request{Op: command.Submit}, s)
				x, _, err := engine.begin(t.Context(), in, bytes.NewReader(wire), f, false)
				if err != nil {
					t.Fatal(err)
				}
				if err := x.publish(t.Context(), in, finishCommand(t, x)); err != nil {
					t.Fatal(err)
				}
				return derivedID(f.Seed, "job", 1)
			}}
		})

	}
	for _, op := range []command.Op{command.Submit, command.SubmitNotify, command.QueueReplicas} {
		run(fmt.Sprintf("submission-%d", op), func(t *testing.T, e *env) trial {
			// Keep the common prefix beyond the inline key and retain
			// externalized receiver data.
			for _, name := range []string{"z", "a" + pageText, "a" + pageText + "z"} {
				must(t, e.q.SetReceiver(e.ctx, "p", name, contract.Receiver{Event: contract.EventSubmitted, URL: "https://example.invalid/" + pageText}))
			}
			s := spec("compile")
			s.SubmissionKey = "key"
			s.SharedInputs = map[string]contract.SharedInput{"archive": {NAS: "archive", Manifest: files(keys[:2])}}
			r := contract.SubmitRequest{Spec: s}
			if op == command.SubmitNotify {
				r.NotifyTarget = "completed"
				must(t, e.q.SetReceiver(e.ctx, "p", r.NotifyTarget, contract.Receiver{URL: "https://example.invalid/hook"}))
			}
			if op == command.QueueReplicas {
				r.QueueReplicas = true
				r.Spec.Class, r.Spec.Preemptible = "interactive", true
				r.Spec.FanOut = &contract.FanOut{Pieces: []contract.FanOutPiece{{Key: "a"}, {Key: "b"}}}
			}
			return trial{req: command.Request{Op: op, First: r.NotifyTarget}, body: r.Spec, method: "submit", canonical: r, apply: func(f command.Facts) (any, error) { return admit(t, e, r, f) }}
		})
	}
	for _, op := range []command.Op{command.Cancel, command.CancelKey, command.Pause, command.Resume} {
		run(fmt.Sprintf("control-%d", op), func(t *testing.T, e *env) trial {
			s := spec("control")
			s.SubmissionKey = "control"
			if op == command.CancelKey {
				s.Project = pageText
			}
			j := e.stored(e.submit(s).ID)
			// Keep each file source in every operation, with a whole
			// step's worth in one input manifest for cancellation.
			j.Spec.Files, j.Outputs = files(keys[:2]), files(keys[:2])
			if op == command.Cancel {
				j.Spec.Files = files(keys)
			}
			j.Outputs["unique-output"] = ref(101)
			j.Checkpoint = &store.Checkpoint{Marker: ref(80), Files: files(keys[:2]), Machine: pageText}
			j.Dependency = &contract.DependencyState{Job: "producer", Piece: "piece", State: "ready", Files: files(keys[:2])}
			j.Spec.SharedInputs = map[string]contract.SharedInput{pageText: {Manifest: files(keys[:2]), SHA256: ref(81).SHA256}}
			j.Reason, j.NeedsYou = pageText, pageText
			j.LastHold = &contract.Hold{Reason: pageText}
			if op == command.Resume {
				j.State = contract.StatePaused
				j.Pause = &contract.JobPause{Reason: pageText}
				j.PauseRevision = 1
			}
			seedJob(t, e, j)
			switch op {
			case command.CancelKey:
				return trial{req: command.Request{Op: op}, body: map[string]string{"project": s.Project, "submission_key": s.SubmissionKey}, method: "cancel-key", canonical: [2]string{s.Project, s.SubmissionKey}, apply: func(command.Facts) (any, error) { return e.q.CancelKey(e.ctx, s.Project, s.SubmissionKey) }}
			case command.Pause:
				return pauseTrial(e, j.ID, contract.PauseJobRequest{Reason: strings.Repeat("&", 16000)})
			case command.Resume:
				return resumeTrial(e, j.ID, contract.ResumeJobRequest{IfRevision: 1})
			}
			return cancelTrial(e, j.ID)
		})
	}
	for _, missing := range []bool{false, true} {
		run(fmt.Sprintf("resolve-missing-%t", missing), func(t *testing.T, e *env) trial {
			producer := e.stored(e.submit(spec("produce")).ID)
			consumer := e.stored(e.submit(spec("consume")).ID)
			producer.State, producer.FinishedAt = contract.StateSucceeded, tptr(e.clock.Now())
			producer.Spec.Outputs = map[string]string{pageText: "output"}
			if !missing {
				producer.Outputs = contract.FileManifest{pageText: ref(2)}
			}
			consumer.Spec.After = &contract.PieceDependency{Job: producer.ID, Outputs: map[string]string{pageText + "dest": pageText}}
			consumer.Dependency = &contract.DependencyState{State: "blocked"}
			seedJob(t, e, producer)
			seedJob(t, e, consumer)
			return trial{event: command.Event{Op: command.ResolveOpened}, method: "resolve", apply: func(command.Facts) (any, error) { return nil, e.q.resolveOpened() }}
		})
	}
	for _, op := range []command.Op{command.SetSetting, command.SetPolicy, command.SetReceiver, command.AddExtension, command.SetParity, command.RemoveParity} {
		run(fmt.Sprintf("admin-%d", op), func(t *testing.T, e *env) trial {
			ctx := e.ctx
			req := command.Request{Op: op}
			switch op {
			case command.SetSetting:
				req.First = "key"
				must(t, e.q.SetSetting(ctx, req.First, []byte("\""+big+"\"")))
				value := json.RawMessage(`{"value":true}`)
				return trial{req: req, method: "setting", body: value, apply: func(command.Facts) (any, error) { return nil, e.q.SetSetting(ctx, req.First, value) }}
			case command.SetPolicy:
				old, err := e.q.SetPolicy(ctx, []byte(DefaultPolicy+"\n#"+big), e.q.policyDoc.Revision)
				must(t, err)
				in := contract.PolicyUpdate{YAML: DefaultPolicy, ExpectedRevision: &old.Revision}
				return trial{req: req, method: "policy", canonical: in, body: in, apply: func(command.Facts) (any, error) {
					_, err := e.q.SetPolicy(ctx, []byte(in.YAML), old.Revision)
					return e.q.policyDoc, err
				}}
			case command.SetReceiver:
				req.First, req.Second = "p", "hook"
				must(t, e.q.SetReceiver(ctx, "p", "hook", contract.Receiver{URL: "https://example.invalid/" + big}))
				r := contract.Receiver{URL: "https://example.invalid/new"}
				return trial{req: req, method: "receiver", canonical: struct {
					Key      string
					Receiver contract.Receiver
				}{"p/hook", r}, body: r, apply: func(command.Facts) (any, error) { return nil, e.q.SetReceiver(ctx, "p", "hook", r) }}
			case command.AddExtension:
				e.q.cfg.Register = environment.Register
				bundle := func(version string) contract.Extension {
					doc := "name: demo\nversion: '" + version + "'\npurpose: test\nplatforms: [cpu]\nrun: [demo]\n"
					return contract.Extension{Files: map[string][]byte{"extension.yaml": []byte(doc)}}
				}
				old := bundle("1")
				old.Files["source"] = []byte(big)
				_, err := e.q.AddExtension(ctx, old)
				must(t, err)
				in := bundle("2")
				return trial{req: req, method: "add-extension", canonical: in, body: in, apply: func(command.Facts) (any, error) { return e.q.AddExtension(ctx, in) }}
			}
			p := contract.ParityApproval{Project: "p", Work: "work", Kind: "cpu", Evidence: big}
			must(t, e.q.SetParity(ctx, p, false))
			p.Evidence = "new"
			method := "set-parity"
			if op == command.RemoveParity {
				method = "remove-parity"
			}
			return trial{req: req, method: method, canonical: p, body: p, apply: func(command.Facts) (any, error) { return nil, e.q.SetParity(ctx, p, op == command.RemoveParity) }}
		})
	}
	for _, op := range []command.Op{command.RecordCompletionDelivery, command.RecordSubmissionDelivery} {
		for _, success := range []bool{false, true} {
			run(fmt.Sprintf("delivery-%d-success-%t", op, success), func(t *testing.T, e *env) trial {
				name := "hook" + pageText
				r := contract.Receiver{URL: "https://example.invalid/" + pageText}
				submission := op == command.RecordSubmissionDelivery
				if submission {
					r.Event = contract.EventSubmitted
				}
				must(t, e.q.SetReceiver(e.ctx, "p", name, r))
				r, err := e.q.Receiver(e.ctx, "p", name)
				must(t, err)
				old := contract.WebhookOutcome{Failures: 2, Receiver: r.Digest(), Error: pageText}
				j := store.Job{ID: "job", Spec: spec("run"), Queued: e.clock.Now(), FinishedAt: tptr(e.clock.Now()), Notify: name, State: contract.StateSucceeded}
				id, finished := j.ID, strings.TrimSuffix(j.FinishedAt.UTC().Format(time.RFC3339Nano), "Z")
				var value any = old
				record := e.q.RecordCompletionDelivery
				if submission {
					d := submissionDelivery(&j, name)
					d.Outcome = old
					id, finished, value, record = d.Payload.ID, "", d, e.q.RecordSubmissionDelivery
					must(t, e.q.write(func(tx *store.Tx) error { return tx.Put(store.SubmissionDeliveries, id, d) }))
				} else {
					seedJob(t, e, j)
					must(t, record(e.ctx, id, old))
				}
				data, err := json.Marshal(value)
				must(t, err)
				ev := command.Event{Op: op, Ordinal: 1, Attempt: 3, Phase: 503, Digest: deliveryBinding(id, string(data), "p/"+name, finished, r.Digest())}
				if success {
					ev.Phase, ev.Success = 0, 1
				}
				return trial{event: ev, method: "delivery", apply: func(command.Facts) (any, error) {
					at := e.clock.Now().Add(20 * time.Second)
					out := contract.WebhookOutcome{Failures: 3, Error: "receiver_http_503", Receiver: r.Digest(), RetryAt: &at}
					if success {
						out = contract.WebhookOutcome{Delivered: true}
					}
					return nil, record(e.ctx, id, out)
				}}
			})
		}
	}
	for _, unsent := range []bool{false, true} {
		run(fmt.Sprintf("custody-unsent-%t", unsent), func(t *testing.T, e *env) trial {
			s := spec("expire")
			id := e.submit(s).ID
			key := store.AttemptID(e.start("worker", "session"))
			e.q.mu.Lock()
			a := *e.q.attempts[key]
			e.q.mu.Unlock()
			e.clock.Advance(time.Minute)
			if unsent {
				a.StartedAt = nil
				a.Unsent = true
			} else {
				a.ExpiredAt = tptr(e.clock.Now())
				j := e.stored(id)
				j.Spec.Project = pageText
				j.WorkRecipe = ""
				seedJob(t, e, j)
			}
			a.Machine, a.Session, a.VariantKey = "disconnected", pageText, pageText
			a.Devices, a.Kept = keys[:2], files(keys[:2])
			if !unsent {
				a.Kept = files(keys)
			}
			must(t, e.q.write(func(tx *store.Tx) error { return tx.PutAttempt(&a) }))
			e.q.mu.Lock()
			e.q.attempts[key] = &a
			e.q.mu.Unlock()
			return cancelTrial(e, id)
		})
	}
	// Drive the complete command sequence against every generated seed.
	// A fresh request identity forces the keyed retry through the executor.
	// Each command reads the preceding one's published projection.
	// Small command inputs let the seeded schema field drive the test.
	sequence := func(t *testing.T, e *env, id string, running bool) trial {
		j := e.stored(id)
		producer := e.stored(e.submit(spec("producer")).ID)
		producer.State, producer.FinishedAt = contract.StateSucceeded, tptr(e.clock.Now())
		producer.Outputs = contract.FileManifest{"output": ref(128)}
		producer.Spec.Outputs = map[string]string{"output": "value"}
		seedJob(t, e, producer)
		consumer := j
		if running {
			consumer = e.stored(e.submit(spec("blocked")).ID)
		}
		consumer.Spec.After = &contract.PieceDependency{Job: producer.ID, Outputs: map[string]string{"result": "output"}}
		consumer.Dependency = &contract.DependencyState{State: "blocked"}
		if consumer.Spec.Outputs == nil {
			consumer.Spec.Outputs = map[string]string{}
		}
		consumer.Spec.Outputs["out"] = "result"
		seedJob(t, e, consumer)
		resolve := trial{event: command.Event{Op: command.ResolveOpened}, method: "resolve", apply: func(command.Facts) (any, error) { return nil, e.q.resolveOpened() }}

		s := spec("bound")
		s.SubmissionKey = "bound"
		s.SharedInputs = map[string]contract.SharedInput{"archive": {NAS: "archive", Manifest: contract.FileManifest{"input": ref(1)}}}
		s.After = &contract.PieceDependency{Job: consumer.ID, Outputs: map[string]string{"result": "out"}}
		if consumer.Spec.Project != s.Project {
			// A migrated project can exceed today's structured input
			// budget. The submit still reads its producer's projection.
			s.After = consumer.Spec.After
		}
		r := contract.SubmitRequest{Spec: s}
		hook := contract.Receiver{URL: "https://example.invalid/hook", Event: contract.EventSubmitted}
		must(t, e.q.SetReceiver(e.ctx, s.Project, "hook", hook))
		hook, err := e.q.Receiver(e.ctx, s.Project, "hook")
		must(t, err)
		var delivery command.Event
		submit := trial{req: command.Request{Op: command.Submit}, body: s, method: "submit", canonical: r, apply: func(f command.Facts) (any, error) {
			result, err := admit(t, e, r, f)
			if err != nil {
				return nil, err
			}
			job := e.stored(result.(string))
			d := submissionDelivery(&job, "hook")
			raw, err := json.Marshal(d)
			must(t, err)
			delivery = command.Event{Op: command.RecordSubmissionDelivery, Ordinal: 1, Attempt: 1, Success: 1, Digest: deliveryBinding(d.Payload.ID, string(raw), "p/hook", "", hook.Digest())}
			return result, nil
		}}
		retry := submit
		retry.apply = func(command.Facts) (any, error) {
			got, err := e.q.Submit(e.ctx, r)
			return got.ID, err
		}
		deliver := trial{eventSource: &delivery, method: "delivery", apply: func(command.Facts) (any, error) {
			heads, _, _, err := e.q.SubmissionHeads(e.ctx, e.clock.Now())
			if err != nil || len(heads) != 1 {
				t.Fatalf("submission obligations: %d %v", len(heads), err)
			}
			return nil, e.q.RecordSubmissionDelivery(e.ctx, heads[0].Payload.ID, contract.WebhookOutcome{Delivered: true})
		}}
		pause := contract.PauseJobRequest{Reason: "pause"}
		target := id
		if running {
			// The live attempt participates in the yield and the stop
			// upgrade. Its sibling request can resume immediately.
			target = consumer.ID
			yield := contract.PauseJobRequest{Project: j.Spec.Project, Reason: "lend", Yield: true, ConfirmRestart: true, IfAttempt: &j.Attempt}
			resolve.follow = append(resolve.follow, pauseTrial(e, id, yield))
		}
		resolve.follow = append(resolve.follow, submit, retry, deliver, pauseTrial(e, target, pause),
			resumeTrial(e, target, contract.ResumeJobRequest{IfRevision: 1}), cancelTrial(e, id))
		return resolve
	}
	// Walk the durable schema with values that spill across pages. The
	// command matrix above separately exercises fields and collections
	// exceeding the entire step budget.
	pageKeys := []string{"a" + pageText, "b" + pageText}
	type mutation struct {
		path string
		fill func(reflect.Value)
	}
	type access func(reflect.Value, func(reflect.Value))
	for _, typ := range []reflect.Type{reflect.TypeFor[store.Job](), reflect.TypeFor[store.Attempt]()} {
		var fields []mutation
		// Visit a recursive type once per path. A stage embeds another
		// Spec, whose fields are already exercised by the outer job.
		ancestors := map[reflect.Type]bool{}
		var walk func(reflect.Type, string, access)
		walk = func(typ reflect.Type, path string, visit access) {
			if ancestors[typ] {
				return
			}
			ancestors[typ] = true
			defer delete(ancestors, typ)
			switch path {
			// Pipeline membership is a structural link like Parent and Piece.
			// TestResidentPipelineLeaseCustody migrates a real leased family.
			case "Job.ID", "Job.State", "Job.Parent", "Job.Piece", "Job.Children", "Job.Pipeline", "Job.Pause", "Job.Dependency", "Job.Priority",
				"Job.Spec.After", "Job.Spec.FanOut", "Job.Spec.Advanced", "Job.Spec.SubmissionKey", "Job.Spec.Class", "Job.Spec.Priority", "Job.Spec.JobPriority",
				"Attempt.Ref", "Attempt.Stop.Cause", "Attempt.Outcome", "Attempt.Phase", "Attempt.WorkerStop":
				return
			}
			if typ == reflect.TypeFor[time.Time]() || typ == reflect.TypeFor[contract.AttemptRef]() || typ == reflect.TypeFor[contract.FileRef]() {
				return
			}
			add := func(fill func(reflect.Value)) {
				fields = append(fields, mutation{path, func(root reflect.Value) { visit(root, fill) }})
			}
			switch typ.Kind() {
			case reflect.Pointer:
				walk(typ.Elem(), path, func(root reflect.Value, fill func(reflect.Value)) {
					visit(root, func(v reflect.Value) {
						if v.IsNil() {
							v.Set(reflect.New(typ.Elem()))
						}
						fill(v.Elem())
					})
				})
			case reflect.Struct:
				for i := range typ.NumField() {
					field := typ.Field(i)
					if !field.IsExported() || field.Tag.Get("json") == "-" {
						continue
					}
					walk(field.Type, path+"."+field.Name, func(root reflect.Value, fill func(reflect.Value)) {
						visit(root, func(v reflect.Value) { fill(v.Field(i)) })
					})
				}
			case reflect.String:
				add(func(v reflect.Value) {
					if path == "Job.Spec.StartWindow" {
						v.SetString(strings.Repeat("0", len(pageText)) + "1s")
					} else {
						v.SetString(pageText)
					}
				})
			case reflect.Map:
				add(func(v reflect.Value) {
					if v.IsNil() {
						v.Set(reflect.MakeMap(typ))
					}
					for i, key := range pageKeys {
						value := reflect.Zero(typ.Elem())
						if typ.Elem() == reflect.TypeFor[contract.FileRef]() {
							value = reflect.ValueOf(ref(i + 1))
						}
						v.SetMapIndex(reflect.ValueOf(key).Convert(typ.Key()), value)
					}
				})
				walk(typ.Elem(), path+"[]", func(root reflect.Value, fill func(reflect.Value)) {
					visit(root, func(v reflect.Value) {
						if v.IsNil() {
							v.Set(reflect.MakeMap(typ))
						}
						key := reflect.ValueOf("member").Convert(typ.Key())
						value := reflect.New(typ.Elem()).Elem()
						if old := v.MapIndex(key); old.IsValid() {
							value.Set(old)
						}
						fill(value)
						v.SetMapIndex(key, value)
					})
				})
			case reflect.Slice:
				switch typ.Elem().Kind() {
				case reflect.Uint8:
					add(func(v reflect.Value) {
						if typ == reflect.TypeFor[json.RawMessage]() {
							v.SetBytes([]byte("\"" + pageText + "\""))
						} else {
							v.SetBytes([]byte(pageText))
						}
					})
				case reflect.String:
					add(func(v reflect.Value) {
						list := reflect.MakeSlice(typ, len(pageKeys), len(pageKeys))
						for i, key := range pageKeys {
							list.Index(i).SetString(key)
						}
						v.Set(list)
					})
				default:
					walk(typ.Elem(), path+"[]", func(root reflect.Value, fill func(reflect.Value)) {
						visit(root, func(v reflect.Value) {
							if v.Len() == 0 {
								v.Set(reflect.MakeSlice(typ, 1, 1))
							}
							fill(v.Index(0))
						})
					})
				}
			}
		}
		walk(typ, typ.Name(), func(root reflect.Value, fill func(reflect.Value)) { fill(root) })
		t.Logf("%s: %d oversized field paths", typ.Name(), len(fields))
		run("schema-"+typ.Name()+"-all", func(t *testing.T, e *env) trial {
			inflate := func(record any) {
				for _, field := range fields {
					t.Log(field.path)
					field.fill(reflect.ValueOf(record).Elem())
				}
			}
			id := e.submit(spec("schema")).ID
			if typ == reflect.TypeFor[store.Job]() {
				j := e.stored(id)
				inflate(&j)
				j.Inputs = "" // names a stored manifest
				if shared := j.Spec.SharedInputs["member"]; shared.SHA256 != "" {
					// An uploaded archive uses its SHA256 as a file-store
					// identity. Keep oversized metadata on a NAS input.
					if shared.NAS == "" {
						shared.NAS = "archive"
						j.Spec.SharedInputs["member"] = shared
					}
					local := ref(81)
					j.Spec.SharedInputs["uploaded"] = contract.SharedInput{SHA256: local.SHA256, SizeBytes: local.SizeBytes}
				}
				seedJob(t, e, j)
			} else {
				attempt := store.AttemptID(e.start("worker", "session"))
				e.q.mu.Lock()
				a := *e.q.attempts[attempt]
				e.q.mu.Unlock()
				a.Machine = "disconnected"
				inflate(&a)
				must(t, e.q.write(func(tx *store.Tx) error { return tx.PutAttempt(&a) }))
				e.q.mu.Lock()
				e.q.attempts[attempt] = &a
				e.q.mu.Unlock()
			}
			return sequence(t, e, id, typ == reflect.TypeFor[store.Attempt]())
		})
	}
}

func workerChoices(e *executor, term uint64) command.Facts {
	f := testChoices(e)
	f.Term = term
	f.Clock = t0.Add(time.Duration(f.Sequence) * time.Second).UnixNano()
	f.Arrival = f.Clock - int64(5*time.Millisecond)
	f.OpenedAt = t0.Add(time.Duration(term) * time.Millisecond).UnixNano()
	return f
}

func workerCommand(t *testing.T, e *executor, op command.Op, body any, term uint64) (decisionReceipt, *paged.Root, error) {
	t.Helper()
	return workerCommandAt(t, e, op, body, workerChoices(e, term))
}

func workerCommandAt(t *testing.T, e *executor, op command.Op, body any, f command.Facts) (decisionReceipt, *paged.Root, error) {
	t.Helper()
	in, raw := captureAdmin(t, command.Request{Op: op}, body)
	x, prior, err := e.begin(t.Context(), in, bytes.NewReader(raw), f, false)
	if err != nil {
		return decisionReceipt{}, nil, err
	}
	if prior != nil {
		return *prior, nil, nil
	}
	got, err := x.finishPrivate(t.Context())
	if err != nil {
		return decisionReceipt{}, nil, err
	}
	checkDecision(t, in, raw, got)
	if err := x.publish(t.Context(), in, got); err != nil {
		return decisionReceipt{}, nil, err
	}
	return x.receipt, &x.seal.Root, nil
}

func checkinCommand(t *testing.T, e *executor, body any, term uint64) contract.CheckinReply {
	t.Helper()
	receipt, committed, err := workerCommand(t, e, command.Checkin, body, term)
	if err != nil {
		t.Fatal(err)
	}
	var reply contract.CheckinReply
	if err := e.data.Read(t.Context(), func(v *paged.View) error {
		var err error
		reply, err = receipt.checkinReply(v, contract.CheckinBinding{Cluster: "test", Term: term}, committed)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	return reply
}

// A check-in the queue decides late still carries the worker's own reading.
// Queue latency must not withhold the machine with "no current RAM reading"
// (12-14: 5-18 s check-ins withheld the fleet). A retransmission, which
// follows a failure and can carry a reading frozen before it, is stale.
func TestCommandSlowCheckinKeepsSample(t *testing.T) {
	t.Parallel()
	e := testExecutor(t, t.TempDir())
	commandBase(t, e)
	for round, retry := range []bool{false, true} {
		c := workerRound(uint64(round + 1))
		c.Retry = retry
		f := workerChoices(e, 2)
		f.Arrival = f.Clock - int64(18*time.Second)
		if _, _, err := workerCommandAt(t, e, command.Checkin, c, f); err != nil {
			t.Fatal(err)
		}
		must(t, e.data.Read(t.Context(), func(v *paged.View) error {
			var sample placementSample
			if err := readJSON(v, workerKey(workerSample, c.Machine), &sample); err != nil {
				return err
			}
			if sample.Report.Sample.MemoryStale != retry || len(sample.Report.Sample.Pools) == 0 {
				t.Fatalf("retry=%v: stale=%v", retry, sample.Report.Sample.MemoryStale)
			}
			return nil
		}))
	}
}

// Replay a delayed decision and a lost acknowledgement under steady
// admission. Report wall costs independently of the injected queue delay.
func TestCommandDecisionReplay(t *testing.T) {
	t.Parallel()
	t.Run("isolated", func(t *testing.T) { decisionReplay(t, false) })
	t.Run("serving", func(t *testing.T) { decisionReplay(t, true) })
}

func decisionReplay(t *testing.T, serving bool) {
	e := testExecutor(t, t.TempDir())
	commandBase(t, e)
	if serving {
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan struct{})
		go func() { defer close(done); e.data.RunCollection(ctx) }()
		defer func() { cancel(); <-done }()
	}
	clock := contract.NewFakeClock(t0.Add(time.Second))
	var checkins, submits, syncs, cleanup []time.Duration
	for i := range 100 {
		s := spec("work")
		s.SubmissionKey = fmt.Sprint("job-", i)
		start := time.Now()
		jobCommandAt(t, e, command.Request{Op: command.Submit}, s, workerChoices(e, 2))
		submits = append(submits, time.Since(start))
		c := workerRound(uint64(i + 1))
		c.Sample.At = clock.Now()
		c.Attempts = []contract.AttemptReport{{Ref: contract.AttemptRef{Job: "released", Attempt: 1}, Phase: contract.PhaseReleased}}
		f := workerChoices(e, 2)
		f.Arrival = clock.Now().UnixNano()
		if i == 49 {
			clock.Advance(18 * time.Second)
		}
		f.Clock = clock.Now().UnixNano()
		before := e.data.Stats()
		start = time.Now()
		receipt, root, err := workerCommandAt(t, e, command.Checkin, c, f)
		must(t, err)
		checkins = append(checkins, time.Since(start))
		after := e.data.Stats()
		syncs = append(syncs, after.Sync-before.Sync)
		cleanup = append(cleanup, after.Cleanup-before.Cleanup)
		if !serving && after.Reclaims != before.Reclaims {
			t.Fatal("check-in performed collection")
		}
		if i == 49 {
			c.Retry = true
			retry, committed, err := workerCommand(t, e, command.Checkin, c, 2)
			must(t, err)
			if committed != nil || root == nil || *root != e.data.Current() || !reflect.DeepEqual(retry.Round, receipt.Round) {
				t.Fatal("lost reply changed round or published another decision")
			}
		}
		clock.Advance(time.Second)
	}
	if serving && e.data.Stats().Reclaims == 0 {
		t.Fatal("serving collector made no progress")
	}
	for name, samples := range map[string][]time.Duration{"submit": submits, "checkin": checkins, "sync": syncs, "cleanup": cleanup} {
		slices.Sort(samples)
		t.Logf("%s n=%d p50=%s p99=%s max=%s", name, len(samples), samples[49], samples[98], samples[99])
	}
	checkPools(t, e)
}

// Measure replay over 100 alternating submissions and check-ins, with
// periodic planning decisions and collection active.
func TestContendedPlanReplay(t *testing.T) {
	e := testExecutor(t, t.TempDir())
	commandBase(t, e)
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() { defer close(done); e.data.RunCollection(ctx) }()
	defer func() { cancel(); <-done }()
	in, err := (command.Event{Op: command.Plan}).Input()
	must(t, err)
	var reports, redos, waits []time.Duration
	for group := range 4 {
		for i := range 25 {
			n := group*25 + i
			s := spec("work")
			s.SubmissionKey = fmt.Sprint("job-", n)
			jobCommandAt(t, e, command.Request{Op: command.Submit}, s, workerChoices(e, 2))
			c := workerRound(uint64(n + 1))
			c.Attempts = []contract.AttemptReport{{Ref: contract.AttemptRef{Job: "released", Attempt: 1}, Phase: contract.PhaseReleased}}
			arrival := time.Now()
			if i == 24 {
				x, _, err := e.begin(ctx, in, bytes.NewReader(nil), workerChoices(e, 2), false)
				must(t, err)
				redos = append(redos, time.Since(arrival))
				f, err := x.finishPrivate(ctx)
				must(t, err)
				must(t, x.publish(ctx, in, f))
				waits = append(waits, time.Since(arrival))
			}
			_, _, err := workerCommand(t, e, command.Checkin, c, 2)
			must(t, err)
			reports = append(reports, time.Since(arrival))
		}
	}
	slices.Sort(reports)
	t.Logf("recompute=%v queued=%v checkin n=%d p50=%s p99=%s max=%s", redos, waits, len(reports), reports[49], reports[98], reports[99])
}

func TestReturnedDecisionTiming(t *testing.T) {
	t.Parallel()
	e := testExecutor(t, t.TempDir())
	commandBase(t, e)
	o := terminalOwner{clock: contract.SystemClock{}, exec: e, ctx: t.Context(), term: 2}
	in, raw := captureAdmin(t, command.Request{Op: command.Checkin}, workerRound(1))
	for _, duplicate := range []bool{false, true} {
		src := io.NewSectionReader(bytes.NewReader(raw), 0, int64(len(raw)))
		c, _, err := o.Decide(t.Context(), 2, in, src, workerChoices(e, 2), false, nil)
		must(t, err)
		d := c.Timing
		t.Logf("duplicate=%t timing=%+v", c.Duplicate, d)
		if c.Duplicate != duplicate || d.Prepare <= 0 || d.Wait <= 0 || d.Agreement != 0 || (d.Apply > 0) == duplicate || (!duplicate && d.Sync <= 0) {
			t.Fatalf("incorrect returned-owner timing %+v", d)
		}
	}
}

func TestCommandRoundSnapshot(t *testing.T) {
	t.Parallel()
	e := testExecutor(t, t.TempDir())
	commandBase(t, e)
	report := workerRound(1)
	ref := contract.AttemptRef{Job: "released", Attempt: 1}
	report.Attempts = []contract.AttemptReport{{Ref: ref, Phase: contract.PhaseReleased}}
	wire := func(c contract.Checkin, extra string) json.RawMessage {
		raw, err := json.Marshal(c)
		if err != nil {
			t.Fatal(err)
		}
		return bytes.Replace(raw, []byte(`"sample":{`), []byte(`"sample":{"next_reading":`+extra+`,`), 1)
	}
	first := checkinCommand(t, e, wire(report, "8"), 2)
	if first.Binding.Replayed || !reflect.DeepEqual(first.ReleaseAcks, []contract.AttemptRef{ref}) {
		t.Fatal("first delivery did not reconcile")
	}
	dir := t.TempDir()
	before, err := e.data.Save(t.Context(), dir)
	if err != nil {
		t.Fatal(err)
	}
	file, err := os.Open(filepath.Join(dir, "snapshot.bin"))
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	successor := testExecutor(t, t.TempDir())
	if err := successor.data.Install(t.Context(), file); err != nil {
		t.Fatal(err)
	}
	report.Retry = true
	replay := checkinCommand(t, successor, wire(report, "9"), 3)
	if !replay.Binding.Replayed || !reflect.DeepEqual(replay.ReleaseAcks, first.ReleaseAcks) || len(replay.Directives) != 0 || successor.data.Current() != before {
		t.Fatal("reinterpreted or replayed the original inventory")
	}
	// The round names the request. A retry that a later release reads
	// differently (here, a changed reading) replays the round's decision.
	different := report
	different.Sample.FreeCPUs++
	if again := checkinCommand(t, successor, wire(different, "8"), 3); !again.Binding.Replayed || !reflect.DeepEqual(again.ReleaseAcks, first.ReleaseAcks) {
		t.Fatal("a differently read retry was not its round's decision")
	}
	report.Round++
	report.Retry = false
	if checkinCommand(t, successor, report, 3).Binding.Replayed {
		t.Fatal("fresh round replayed")
	}
	oldest := report
	for i := range 80 {
		report.PreviousSession, report.Session, report.Round = report.Session, fmt.Sprint("successor-", i), 1
		checkinCommand(t, successor, report, 3)
	}
	oldest.Round, oldest.PreviousSession = 100, report.Session
	if _, _, err := workerCommand(t, successor, command.Checkin, oldest, 3); !errors.Is(err, command.ErrConflict) {
		t.Fatalf("retired session returned: %v", err)
	}
	checkPools(t, successor)
}

func TestCommandWorkerLifecycle(t *testing.T) {
	t.Parallel()
	const manifestFiles = 257
	manifest := func(t *testing.T, name string) contract.FileManifest {
		t.Helper()
		files := make(contract.FileManifest, manifestFiles)
		prefix := name + "/" + strings.Repeat("segment/", 30)
		for i := range manifestFiles {
			files[fmt.Sprintf("%s%04d", prefix, i)] = ref(i + 1)
		}
		wire, err := json.Marshal(files)
		must(t, err)
		if len(wire) <= paged.PageSize {
			t.Fatalf("manifest fits on one page: %d bytes", len(wire))
		}
		return files
	}
	for _, scenario := range []string{"shared lock", "checkpoint", "retained inputs"} {
		t.Run("migration "+scenario, func(t *testing.T) {
			e := newEnv(t)
			e.q.cfg.Register, e.q.cfg.Variants = environment.Register, environment.Variants
			s := spec("run")
			switch scenario {
			case "shared lock":
				const doc = `name: shared
version: '1'
purpose: test
variants:
  - target: {os: linux, arch: amd64, platform: cpu}
    environments:
      one: &lock {lock_file: requirements.txt, python: '3.12'}
      two: *lock
      three: *lock
    execution: {main: {command: [run], environment: one}}
`
				bundle := contract.Extension{Files: map[string][]byte{
					"extension.yaml":   []byte(doc),
					"requirements.txt": bytes.Repeat([]byte("# padding\n"), 85000),
				}}
				_, err := e.q.AddExtension(t.Context(), bundle)
				must(t, err)
				s = spec()
				s.Extension = "shared"
			case "retained inputs":
				e.blobs.add(ref(1), ref(2))
				s.Files = contract.FileManifest{"input": ref(1)}
			}
			j := e.submit(s)
			if scenario == "shared lock" {
				e.checkin("worker", "first")
				e.tick()
				offer, journal, _ := migrateCommands(t, e)
				must(t, journal.Close())
				c := workerRound(1)
				c.ControlBytes = contract.ControlBytes
				ad := checkinCommand(t, offer, c, 2)
				if len(ad.Offers) != 1 {
					t.Fatalf("expected one offer, got %d", len(ad.Offers))
				}
				pin, err := os.CreateTemp(t.TempDir(), "extension")
				must(t, err)
				must(t, offer.streamLaunch(t.Context(), c.Machine, c.Session, c.Ledger, ad.Offers[0], 0, pin))
				h, err := launch.Read(pin, ad.Offers[0], nil)
				must(t, err)
				must(t, pin.Close())
				l := h.Launch
				if l.Extension == nil || l.Variant.Environment == nil || l.Variant.Environment.Files != nil {
					t.Fatal("offer did not reference the bundle")
				}
				selected := environment.BindExtensionRecipes(l.Variant, l.Extension)
				if !reflect.DeepEqual(selected.Environment, e.q.variants[j.ID][0].Environment) {
					t.Fatal("staged recipe differs from standalone")
				}
				checkPools(t, offer)
			}
			a := e.start("worker", "first")
			if a.Job != j.ID {
				t.Fatal("expected running job")
			}
			if scenario == "checkpoint" {
				p := contract.CheckpointPublication{Ref: a, Machine: "worker", Session: "first", Marker: ref(800), SaveSeconds: 1.25,
					Checkpoint: contract.FileCheckpoint{Generation: 7, Files: manifest(t, "part")}}
				e.blobs.add(refs(checkpointFiles(p))...)
				ack, err := e.q.PublishCheckpoint(t.Context(), p)
				must(t, err)
				if !ack.Accepted {
					t.Fatal("expected checkpoint")
				}
			}
			if scenario == "retained inputs" {
				queued := spec("waiting")
				queued.Files = contract.FileManifest{"other": ref(2)}
				for i := range 256 {
					queued.Files[fmt.Sprintf("piece/%03d", i)] = ref(i + 2)
				}
				e.blobs.add(refs(queued.Files)...)
				e.submit(queued)
			}
			e.q.mu.Lock()
			e.q.planning = true
			e.q.mu.Unlock()
			digest := e.stored(a.Job).Spec.ExtensionDigest
			r, journal, _ := migrateCommands(t, e)
			must(t, journal.Close())
			if digest != "" {
				must(t, r.data.Read(t.Context(), func(v *paged.View) error {
					key, err := store.PagedData(v, store.Extensions, digest)
					must(t, err)
					record, err := v.Seek(key)
					must(t, err)
					if record.Size <= paged.StepPages*paged.PageSize {
						t.Fatalf("extension too small: %d", record.Size)
					}
					t.Logf("registered extension %d bytes", record.Size)
					return nil
				}))
			}
			syncClock := func() {
				f := workerChoices(r, 2)
				e.clock.Advance(time.Unix(0, f.Clock).Sub(e.clock.Now()))
			}
			syncClock()
			c := workerRound(1)
			c.Attempts = []contract.AttemptReport{running(a)}
			want, err := e.q.Checkin(t.Context(), c)
			must(t, err)
			var got contract.CheckinReply
			if digest == "" {
				got = checkinCommand(t, r, c, 2)
			} else {
				var run *execution
				r, run = replayWorkerRound(t, r, c, func(_ *paged.Batch, cur *paged.Cursor) bool {
					if cur.Phase != custodyExtensions || cur.Pair[0].Offset == 0 {
						return false
					}
					t.Logf("reopen extension scan at byte %d of %d", cur.Pair[0].Offset, cur.Pair[0].Record.Size)
					return true
				})
				must(t, r.data.Read(t.Context(), func(v *paged.View) error {
					var err error
					got, err = run.receipt.checkinReply(v, contract.CheckinBinding{Cluster: "test", Term: 2}, &run.seal.Root)
					return err
				}))
			}
			got.Needed = readWorkerDemand(t, r, got)
			if !maps.Equal(got.Needed, want.Needed) || !slices.Equal(got.ReleaseAcks, want.ReleaseAcks) {
				t.Errorf("round needed=%v, releases=%v, want %v, %v", got.Needed, got.ReleaseAcks, want.Needed, want.ReleaseAcks)
			}
			syncClock()
			result := contract.AttemptResult{Ref: a, Machine: c.Machine, Session: c.Session, Success: true, Released: true}
			must(t, e.q.Complete(t.Context(), result))
			expected := e.stored(j.ID)
			receipt, _, err := workerCommand(t, r, command.Complete, result, 2)
			must(t, err)
			retry, committed, err := workerCommand(t, r, command.Complete, result, 2)
			must(t, err)
			if committed != nil || !reflect.DeepEqual(receipt, retry) {
				t.Fatal("completion replay changed the receipt")
			}
			if digest != "" {
				// A finished job's status names the extension it ran, on
				// both the standalone and the returned-member read (#2050).
				local, err := e.q.Job(t.Context(), j.ID)
				must(t, err)
				must(t, r.data.Read(t.Context(), func(v *paged.View) error {
					q, _, _, err := r.planImage(v, workerChoices(r, 2))
					if err != nil {
						return err
					}
					member, err := r.jobAt(v, queueView{Queue: q, pin: v, finished: &r.finished}, j.ID)
					if err != nil {
						return err
					}
					want := contract.ExtensionSelection{Name: "shared", Version: "1", Digest: digest}
					if local.State != contract.StateSucceeded || member.State != contract.StateSucceeded ||
						local.Extension == nil || *local.Extension != want || member.Extension == nil || *member.Extension != want {
						t.Fatalf("finished extension local %s %+v member %s %+v, want %+v", local.State, local.Extension, member.State, member.Extension, want)
					}
					return nil
				}))
			}
			if scenario == "retained inputs" {
				syncClock()
				c.Round++
				c.Attempts = nil
				want, err := e.q.Checkin(t.Context(), c)
				must(t, err)
				got := checkinCommand(t, r, c, 2)
				got.Needed = readWorkerDemand(t, r, got)
				if !maps.Equal(got.Needed, want.Needed) || len(got.Needed) != 256 || got.Needed[contract.FileKey(ref(1))] != "" {
					t.Fatalf("after completion got %d protected inputs, want %d", len(got.Needed), len(want.Needed))
				}
			}
			drainFileRenewals(t, r)
			must(t, r.data.Read(t.Context(), func(v *paged.View) error {
				saved, err := loadJob(v, j.ID)
				must(t, err)
				if saved.State != expected.State || saved.Revision != expected.Revision || !reflect.DeepEqual(saved.Checkpoint, expected.Checkpoint) {
					t.Fatalf("result=%s/%d want %s/%d, checkpoint equal=%t", saved.State, saved.Revision, expected.State, expected.Revision, reflect.DeepEqual(saved.Checkpoint, expected.Checkpoint))
				}
				if expected.Checkpoint != nil {
					control, err := loadControl(v, j.ID)
					must(t, err)
					if saved.CheckpointRef == 0 || control.Checkpoint == nil || len(control.Checkpoint.Files) != 0 {
						t.Fatal("checkpoint not held by reference")
					}
					for _, file := range []contract.FileRef{expected.Checkpoint.Marker, ref(1), ref(manifestFiles)} {
						var record store.File
						ok, err := pagedRow(v, store.Files, file.SHA256, &record)
						if err != nil || !ok || !record.Seen.Equal(*expected.FinishedAt) {
							t.Fatalf("checkpoint retention %s at %v: %v", file.SHA256, record.Seen, err)
						}
					}
				}
				return v.Verify()
			}))
			checkPools(t, r)
		})
	}

	for _, restricted := range []bool{false, true} {
		t.Run(fmt.Sprintf("idle peer restricted=%t", restricted), func(t *testing.T) {
			e := newEnv(t)
			e.q.cfg.Variants = environment.Variants
			job := e.submit(spec("train"))
			a := e.start("worker", "first")
			if a.Job != job.ID {
				t.Fatal("unexpected start")
			}
			for _, host := range []struct {
				name string
				ram  uint64
			}{{"worker", 24}, {"idle", 96}} {
				c := workerRound(1)
				c.Machine = host.name
				c.Inventory.RAMBytes = host.ram << 30
				c.Sample.Pools[0].CapacityBytes = host.ram << 30
				c.Sample.Pools[0].FreeBytes = host.ram << 30
				if host.name == "worker" {
					c.Attempts = []contract.AttemptReport{running(a)}
				}
				_, err := e.q.Checkin(t.Context(), c)
				must(t, err)
			}
			if restricted {
				doc := strings.Replace(DefaultPolicy, "projects: {}", "projects: {p: {allowed_machines: [worker]}}", 1)
				_, err := e.q.SetPolicy(t.Context(), []byte(doc), 0)
				must(t, err)
			}
			replica, _, _ := migrateCommands(t, e)
			result := contract.AttemptResult{
				Ref: a, Machine: "worker", Session: "first", StartedAt: &t0, Released: true, Outcome: contract.OutcomeJobFault,
				Cause: &contract.Cause{Operation: "memory", Class: "job", Code: contract.CauseMemoryOverExpected, RAMAtReserve: true},
				Peaks: map[string]contract.PoolPeak{"ram": {Bytes: 25 << 30, Expected: 1 << 30, OverE: true, Clean: true}},
			}
			// Read the standalone transition before a background pass
			// can give the queued job another grant.
			e.q.mu.Lock()
			err := e.q.local().complete(result, 0, nil, nil)
			want := *e.q.lookup(job.ID)
			e.q.mu.Unlock()
			must(t, err)
			if restricted && want.Diagnostic != "memory_exceeds_fleet" || !restricted && want.State != contract.StateQueued {
				t.Fatalf("standalone outcome: %s %s", want.State, want.Diagnostic)
			}
			_, _, err = workerCommand(t, replica, command.Complete, result, 2)
			must(t, err)
			must(t, replica.data.Read(t.Context(), func(v *paged.View) error {
				j, err := loadJob(v, job.ID)
				if err != nil {
					return err
				}
				if j.State != want.State || j.Diagnostic != want.Diagnostic || j.Losses != want.Losses {
					t.Fatalf("memory decision: got %s %s, standalone %s %s", j.State, j.Diagnostic, want.State, want.Diagnostic)
				}
				return nil
			}))
			checkPools(t, replica)
		})
	}
	t.Run("displaced peer retains inventory", func(t *testing.T) {
		e := newEnv(t)
		e.q.cfg.Variants = environment.Variants
		e.submit(spec("train"))
		old := e.start("previous", "original")
		e.clock.Advance(machineLossGrace)
		c := workerRound(1)
		c.ControlBytes = contract.ControlBytes
		c.Sample.At = e.clock.Now()
		_, err := e.q.Checkin(t.Context(), c)
		must(t, err)
		e.tick()
		// Seed a displaced grant whose settlement must also fence the
		// original machine. Its probes are larger than a read/write step.
		tools := []string{strings.Repeat("x", contract.WorkerEvidenceLimit-1024)}
		e.q.mu.Lock()
		err = e.q.tx(func(w *txn) error {
			a := w.attempt(store.AttemptID(old))
			if a.ExpiredAt == nil || a.EndedAt != nil {
				return errors.New("expected unsettled expiry")
			}
			a.Stop = &store.StopOrder{Cause: contract.StopMemory, At: w.now}
			w.machine("previous").Inventory.ToolsAsked = tools
			return nil
		})
		e.q.mu.Unlock()
		must(t, err)
		r, _, _ := migrateCommands(t, e)
		ad := checkinCommand(t, r, c, 2)
		if len(ad.Offers) != 1 {
			t.Fatalf("missing replacement: %+v", ad)
		}
		c.Round++
		c.Staged = ad.Offers
		if find(checkinCommand(t, r, c, 2), contract.ActStart) == nil {
			t.Fatal("missing replacement start")
		}
		must(t, r.data.Read(t.Context(), func(v *paged.View) error {
			var prior store.Machine
			ok, err := readWorkerRow(v, store.Machines, "previous", &prior)
			if err != nil || !ok || !prior.MemoryStopAt.Equal(c.Sample.At) || !slices.Equal(prior.Inventory.ToolsAsked, tools) {
				t.Fatalf("peer inventory or fence lost: %v %v", prior.MemoryStopAt, err)
			}
			return nil
		}))
		checkPools(t, r)
	})
	t.Run("large extension and retained private result", func(t *testing.T) {
		e := newEnv(t)
		e.q.cfg.Register, e.q.cfg.Variants = environment.Register, environment.Variants
		ext := contract.Extension{Files: map[string][]byte{
			"extension.yaml": []byte("name: wide\nversion: '1'\npurpose: test\nplatforms: [cpu]\nrun: [wide]\n"),
			"wide":           bytes.Repeat([]byte("x"), 75000),
		}}
		_, err := e.q.AddExtension(t.Context(), ext)
		must(t, err)
		s := spec()
		s.Extension, s.WorkerData = "wide", contract.WorkerDataEphemeral
		job := e.submit(s)
		a := e.start("worker", "first")
		if a.Job != job.ID {
			t.Fatal("expected extension job")
		}
		replica, journal, _ := migrateCommands(t, e)
		c := workerRound(1)
		c.Attempts = []contract.AttemptReport{running(a)}
		checkinCommand(t, replica, c, 2)
		kept := manifest(t, "evidence")
		e.blobs.add(refs(kept)...)
		result := contract.AttemptResult{Ref: a, Machine: c.Machine, Session: c.Session, Released: true, Outcome: contract.OutcomeJobFault, Kept: kept}
		_, _, err = workerCommand(t, replica, command.Complete, result, 2)
		must(t, err)
		must(t, journal.Close())
		must(t, e.q.Complete(t.Context(), result))
		migrated, _, _ := migrateCommands(t, e)
		proof := &contract.DeletionReceipt{Machine: c.Machine, At: t0, Removed: []string{"attempt_tree", "custody_payload"}, Verified: true}
		c.Attempts = []contract.AttemptReport{{Ref: a, Phase: contract.PhaseReleased, PrivateData: true, Deletion: proof}}
		for _, r := range []*executor{migrated, replica} {
			for round := uint64(2); round <= 3; round++ {
				c.Round = round
				ack := checkinCommand(t, r, c, 2)
				if !slices.Equal(ack.DeletionAcks, []contract.AttemptRef{a}) {
					t.Fatalf("missing deletion ack: %+v", ack)
				}
			}
			must(t, r.data.Read(t.Context(), func(v *paged.View) error {
				var raw bytes.Buffer
				ok, err := store.PagedGet(v, store.Attempts, store.AttemptID(a), &raw)
				if err != nil || !ok {
					return errors.Join(err, paged.ErrMissing)
				}
				data, err := loadAttempt(v, raw.Bytes())
				if err != nil {
					return err
				}
				var got store.Attempt
				if err := json.Unmarshal(data, &got); err != nil {
					return err
				}
				if !maps.Equal(got.Kept, kept) || !reflect.DeepEqual(got.Deletion, proof) {
					t.Fatalf("deletion lost result: files=%d receipt=%v", len(got.Kept), got.Deletion)
				}
				return nil
			}))
			checkPools(t, r)
		}
	})
	t.Run("finish across seed and command", func(t *testing.T) {
		e := newEnv(t)
		s := spec("split")
		s.Outputs = map[string]string{"out": "out"}
		s.FanOut = &contract.FanOut{Pieces: []contract.FanOutPiece{{Key: "a"}, {Key: "b"}}}
		parent := e.submit(s)
		first := e.start("worker", "first")
		e.blobs.add(ref(1))
		must(t, e.complete("worker", "first", first, true, "", contract.FileManifest{"out": ref(1)}))
		second := e.start("worker", "first")
		firstKey, secondKey := e.stored(first.Job).Piece, e.stored(second.Job).Piece
		consumer := spec("use")
		consumer.After = &contract.PieceDependency{Job: parent.ID, Outputs: map[string]string{"x": firstKey + "/out", "y": secondKey + "/out"}}
		whole := e.submit(consumer)
		consumer.After = &contract.PieceDependency{Job: parent.ID, Piece: secondKey, Outputs: map[string]string{"in": "out"}}
		piece := e.submit(consumer)
		r, _, _ := migrateCommands(t, e)
		result := contract.AttemptResult{Ref: second, Machine: "worker", Session: "first", Success: true, Released: true, Outputs: contract.FileManifest{"out": ref(2)}}
		_, _, err := workerCommand(t, r, command.Complete, result, 2)
		must(t, err)
		must(t, r.data.Read(t.Context(), func(v *paged.View) error {
			family, err := loadJob(v, parent.ID)
			must(t, err)
			if family.State != contract.StateSucceeded || family.Outputs[firstKey+"/out"] != ref(1) || family.Outputs[secondKey+"/out"] != ref(2) {
				t.Fatalf("family state=%s outputs=%v", family.State, family.Outputs)
			}
			for id, want := range map[string]contract.FileManifest{whole.ID: {"x": ref(1), "y": ref(2)}, piece.ID: {"in": ref(2)}} {
				got, err := loadJob(v, id)
				must(t, err)
				if got.Dependency == nil || !maps.Equal(got.Dependency.Files, want) {
					t.Fatalf("dependent %s: %v", id, got.Dependency)
				}
			}
			return nil
		}))
		checkPools(t, r)
	})
	e := newEnv(t)
	e.q.cfg.Variants = environment.Variants
	c := workerRound(10)
	c.ControlBytes = contract.ControlBytes
	if _, err := e.q.Checkin(t.Context(), c); err != nil {
		t.Fatal(err)
	}
	producer := spec("run")
	producer.Outputs = map[string]string{"out": "out"}
	job := e.submit(producer)
	child := spec("consume")
	child.After = &contract.PieceDependency{Job: job.ID, Outputs: map[string]string{"input": "out"}}
	migrated := e.submit(child).ID
	e.tick()
	replica, _, _ := migrateCommands(t, e)
	submission, _, err := workerCommand(t, replica, command.Submit, child, 2)
	must(t, err)
	var submitted string
	must(t, json.Unmarshal(submission.Result, &submitted))
	grant := contract.AttemptRef{Job: job.ID, Attempt: 1}
	advertisement := checkinCommand(t, replica, c, 2)
	if len(advertisement.Offers) != 1 || advertisement.Offers[0].Ref != grant || len(advertisement.Directives) != 0 || advertisement.Period != busyPeriod {
		t.Fatalf("missing advertisement: %+v", advertisement)
	}
	c.Round++
	c.Staged = advertisement.Offers
	reply := checkinCommand(t, replica, c, 2)
	if start := find(reply, contract.ActStart); start == nil || start.Ref != grant || start.Launch != nil || start.Permit == nil || start.Permit.Digest != c.Staged[0].Digest {
		t.Fatalf("missing committed offer: %+v", reply)
	}
	c.Retry = true
	replay := checkinCommand(t, replica, c, 3)
	if !replay.Binding.Replayed || len(replay.Directives) != 0 {
		t.Fatal("lost reply replayed actions")
	}
	c.Round++
	c.Retry = false
	if start := find(checkinCommand(t, replica, c, 3), contract.ActStart); start == nil || start.Ref != grant {
		t.Fatal("fresh offer changed attempt")
	}
	checkpoint := contract.CheckpointPublication{Ref: grant, Machine: c.Machine, Session: c.Session, Checkpoint: contract.FileCheckpoint{Generation: 2, Files: contract.FileManifest{"state": ref(1)}}, Marker: ref(2)}
	// The next round may race a checkpoint publication while the offer
	// is still unreported. The old staged bytes cannot authorize a resend.
	checkpoint.Checkpoint.Generation = 1
	for i := range 12 {
		name := fmt.Sprintf("%02d/%s", i, strings.Repeat("c", 6000))
		checkpoint.Checkpoint.Files[name] = ref(40 + i)
	}
	_, _, err = workerCommand(t, replica, command.PublishCheckpoint, checkpoint, 3)
	must(t, err)
	c.Round++
	changed := checkinCommand(t, replica, c, 3)
	if len(changed.Directives) != 0 || len(changed.Offers) != 1 || changed.Offers[0].Digest == c.Staged[0].Digest {
		t.Fatal("new checkpoint did not invalidate the previous version")
	}
	pin, err := os.CreateTemp(t.TempDir(), "checkpoint")
	must(t, err)
	must(t, replica.streamLaunch(t.Context(), c.Machine, c.Session, c.Ledger, changed.Offers[0], 0, pin))
	header, err := launch.Read(pin, changed.Offers[0], func(string, contract.FileRef) error {
		return errors.New("resume file escaped into regular inputs")
	})
	must(t, err)
	must(t, pin.Close())
	if header.Launch.Resume == nil || !maps.Equal(header.Launch.Resume.Files, checkpoint.Checkpoint.Files) {
		t.Fatal("checkpoint was not restored from the pin")
	}
	c.Round++
	c.Staged = changed.Offers
	if start := find(checkinCommand(t, replica, c, 3), contract.ActStart); start == nil || start.Permit == nil || start.Permit.Digest != c.Staged[0].Digest {
		t.Fatal("fresh checkpoint version was not admitted")
	}
	c.Round++
	c.Attempts = []contract.AttemptReport{running(grant)}
	checkinCommand(t, replica, c, 3)
	for _, generation := range []int64{2, 1} {
		checkpoint.Checkpoint.Generation = generation
		got, _, err := workerCommand(t, replica, command.PublishCheckpoint, checkpoint, 3)
		var ack contract.CheckpointAck
		if err != nil || json.Unmarshal(got.Result, &ack) != nil || ack.Accepted != (generation == 2) || ack.Generation != 2 {
			t.Fatalf("checkpoint %d: %+v %v", generation, ack, err)
		}
	}
	upload := func(session string, offset int64, data []byte, count int64) error {
		span := &contract.LogSpan{Stream: "combined", Offset: offset, Count: count, Data: data}
		batch := contract.LogBatch{Machine: c.Machine, Session: session, Chunks: []contract.LogChunk{{Ref: grant, Span: span}}}
		_, _, err := workerCommand(t, replica, command.AppendLogs, batch, 3)
		return err
	}
	// Lose the append reply. A retry can have extra bytes by the time
	// the worker returns. Its old cursor still names the original bytes.
	first := []byte{'a', 0xff, '\n'}
	if err := upload(c.Session, 0, first, int64(len(first))); err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	_, err = replica.data.Save(t.Context(), dir)
	must(t, err)
	snapshot, err := os.Open(filepath.Join(dir, "snapshot.bin"))
	must(t, err)
	replica = testExecutor(t, t.TempDir())
	must(t, replica.data.Install(t.Context(), snapshot))
	must(t, snapshot.Close())
	old := c.Session
	c.PreviousSession, c.Session, c.Round = old, "next", 1
	pending := c
	pending.Attempts, pending.Staged = nil, nil
	pending.Incomplete, pending.LedgerComplete = true, false
	checkinCommand(t, replica, pending, 3)
	must(t, replica.data.Read(t.Context(), func(v *paged.View) error {
		var sample placementSample
		err := readJSON(v, workerKey(workerSample, c.Machine), &sample)
		if err == nil && sample.Report.LedgerComplete {
			t.Fatal("a successor session inherited its predecessor's verified ledger")
		}
		return err
	}))
	held := replica.data.Current()
	if err := upload(old, 3, []byte("b"), 1); !errors.Is(err, contract.ErrStale) || replica.data.Current() != held {
		t.Fatalf("retired session appended before complete rebind: %v", err)
	}
	c.Round++
	checkinCommand(t, replica, c, 3)
	before := replica.data.Current()
	if err := upload(old, 3, []byte("b"), 1); !errors.Is(err, contract.ErrStale) {
		t.Fatalf("old session appended after rebind: %v", err)
	}
	if err := upload(c.Session, 3, []byte("b"), 2); !errors.Is(err, command.ErrFormat) {
		t.Fatalf("accepted invalid byte count: %v", err)
	}
	for _, offset := range []int64{0, 1, 4} {
		err := upload(c.Session, offset, append(first, 'b'), 4)
		var conflict *contract.APIError
		if !errors.As(err, &conflict) || conflict.Code != contract.LogCursorConflict || conflict.LogOffset == nil || *conflict.LogOffset != 3 || replica.data.Current() != before {
			t.Fatalf("offset %d replay changed the log or its cursor: %v", offset, err)
		}
	}
	must(t, upload(c.Session, 3, []byte("b"), 1))
	result := contract.AttemptResult{Ref: grant, Machine: c.Machine, Session: c.Session, Success: true, Released: true, Outputs: contract.FileManifest{"out": ref(3)}, Run: time.Second}
	// Both dictionaries and the checkpoint outlive the control page.
	result.Kept = contract.FileManifest{}
	for i := range 12 {
		name := fmt.Sprintf("%02d/%s", i, strings.Repeat("p", 6000))
		result.Outputs[name], result.Kept[name] = ref(4+i), ref(20+i)
	}
	receipt, root, err := workerCommand(t, replica, command.Complete, result, 3)
	if err != nil || root == nil {
		t.Fatal(err)
	}
	again, root, err := workerCommand(t, replica, command.Complete, result, 4)
	if err != nil || root != nil || receipt.Sequence != again.Sequence {
		t.Fatalf("completion applied twice: %v", err)
	}
	if err := upload(c.Session, 4, []byte("c"), 1); !errors.Is(err, contract.ErrStale) {
		t.Fatalf("released grant appended: %v", err)
	}
	if err := replica.data.Read(t.Context(), func(v *paged.View) error {
		var after paged.Key
		var logs []string
		for {
			n, more, err := store.NextRow(v, store.Logs, after)
			if err != nil {
				return err
			}
			if !more {
				break
			}
			var log store.LogRow
			if err := readJSON(v, store.Column(store.Logs, n, "data"), &log); err != nil {
				return err
			}
			logs = append(logs, log.Contents())
			after = store.AfterRow(store.Logs, n)
		}
		if !slices.Equal(logs, []string{string(first), "b"}) {
			t.Fatalf("restored log: %q", logs)
		}
		saved, err := loadJob(v, job.ID)
		if err != nil {
			return err
		}
		if saved.State != contract.StateSucceeded || saved.Checkpoint == nil || saved.Checkpoint.Generation != 2 || !reflect.DeepEqual(saved.Checkpoint.Files, checkpoint.Checkpoint.Files) || !reflect.DeepEqual(saved.Outputs, result.Outputs) {
			t.Fatal("lost terminal result or checkpoint files")
		}
		var kept store.PagedAttempt
		found, err := pagedRow(v, store.Attempts, store.AttemptID(grant), &kept)
		if err != nil || !found {
			t.Fatalf("lost attempt: %v", err)
		}
		raw, err := json.Marshal(kept)
		must(t, err)
		data, err := loadAttempt(v, raw)
		must(t, err)
		var attempt store.Attempt
		must(t, json.Unmarshal(data, &attempt))
		if !reflect.DeepEqual(attempt.Kept, result.Kept) {
			t.Fatal("lost retained files")
		}
		for _, id := range []string{migrated, submitted} {
			consumer, err := loadJob(v, id)
			if err != nil {
				return err
			}
			if consumer.Dependency == nil || consumer.Dependency.Files["input"] != result.Outputs["out"] {
				t.Fatalf("completion did not resolve dependent %s: %v", id, consumer.Dependency)
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	checkPools(t, replica)
}

type launchLink struct {
	file   *os.File
	budget int64
	round  func()
}

func (link *launchLink) Write(p []byte) (int, error) {
	if link.budget <= 0 {
		if link.round == nil {
			return 0, io.ErrUnexpectedEOF
		}
		link.round()
		link.budget = 100_000_000 / 8
	}
	n, err := link.file.Write(p[:min(int64(len(p)), link.budget)])
	link.budget -= int64(n)
	if err != nil || n == len(p) {
		return n, err
	}
	more, err := link.Write(p[n:])
	return n + more, err
}

func TestCommandStagedLaunch(t *testing.T) {
	t.Parallel()
	e := newCommandSource(t)
	e.q.cfg.Variants = environment.Variants
	c := workerRound(1)
	c.ControlBytes = contract.ControlBytes
	c.Inventory.StorageRole = contract.NoRetainedData
	_, err := e.q.Checkin(t.Context(), c)
	must(t, err)
	spec := spec("run")
	spec.Files = contract.FileManifest{}
	pad := strings.Repeat("segment/", 1024)
	for i := range 4096 {
		spec.Files[fmt.Sprintf("file/%04d/%sdata", i, pad)] = ref(1)
	}
	e.blobs.add(ref(1))
	j := e.submit(spec)
	e.tick()
	replica, _, _ := migrateCommands(t, e)
	grant := contract.AttemptRef{Job: j.ID, Attempt: 1}
	check := func() contract.CheckinReply {
		t.Helper()
		c.Round++
		c.Sample.Sequence++
		c.Sample.At = c.Sample.At.Add(busyPeriod)
		r := checkinCommand(t, replica, c, 2)
		for _, msg := range []any{c, r} {
			data, err := json.Marshal(msg)
			if err != nil || len(data)+contract.ControlFraming > contract.ControlBytes {
				t.Fatalf("control message %d: %v", len(data), err)
			}
		}
		return r
	}
	ad := check()
	if len(ad.Offers) != 1 || ad.Offers[0].Bytes < 32<<20 || len(ad.Directives) != 0 {
		t.Fatalf("expected full-size staged advertisement: %+v", ad)
	}
	version := ad.Offers[0]
	file, err := os.CreateTemp(t.TempDir(), "pin")
	must(t, err)
	defer file.Close()
	link := launchLink{file: file, budget: 8_000_003}
	stream := func(offset int64) error {
		return replica.streamLaunch(t.Context(), c.Machine, c.Session, c.Ledger, version, offset, &link)
	}
	if !errors.Is(stream(0), io.ErrUnexpectedEOF) {
		t.Fatal("expected an interrupted download")
	}
	if _, err := launch.Read(file, version, nil); err == nil {
		t.Fatal("partial file verified")
	}
	link.round = func() {
		r := check()
		if !slices.Equal(r.Offers, ad.Offers) || len(r.Directives) != 0 || r.Period != busyPeriod {
			t.Fatal("transfer changed custody or delayed the heartbeat")
		}
	}
	offset, err := file.Seek(0, io.SeekCurrent)
	must(t, err)
	must(t, stream(offset))
	var files int
	header, err := launch.Read(file, version, func(name string, value contract.FileRef) error {
		files++
		if value != spec.Files[name] {
			return launch.ErrInvalid
		}
		return nil
	})
	must(t, err)
	if !ad.NoRetainedData || !header.Launch.NoRetainedData || header.Launch.Variant.MinScratch != attemptDisk(&store.Job{Spec: spec}).DiskDemand(
		e.q.variants[j.ID][0], &contract.MachineView{Inventory: *c.Inventory}, true) {
		t.Fatalf("paged input disk charge on a private launch: %d", header.Launch.Variant.MinScratch)
	}
	if files != len(spec.Files) || header.Launch.Ref != grant || c.Round < 5 {
		t.Fatalf("files=%d round=%d ref=%v", files, c.Round, header.Launch.Ref)
	}
	c.Staged = []contract.LaunchVersion{version}
	c.Staged[0].Bytes--
	if len(check().Directives) != 0 {
		t.Fatal("accepted a different pin")
	}
	c.Staged[0] = version
	c.Sample.MemoryStale = true
	if len(check().Directives) != 0 {
		t.Fatal("accepted a stale sample")
	}
	c.Sample.MemoryStale = false
	// A fresh shortage retires the grant. Fork the staged state so the
	// successor and cancellation checks still exercise a live version.
	// Copy at the SQLite layer so setup doesn't stream and reinstall the
	// same 32 MiB manifest through the snapshot protocol.
	fork := forkProjection(t, replica)
	report := c
	report.Round++
	report.Sample.Sequence++
	report.Sample.Pools = slices.Clone(c.Sample.Pools)
	report.Sample.Pools[0].FreeBytes = 0
	if got := checkinCommand(t, fork, report, 2); len(got.Directives)+len(got.Offers) != 0 {
		t.Fatalf("accepted a start without room: %+v", got)
	}
	if err := fork.streamLaunch(t.Context(), c.Machine, c.Session, c.Ledger, version, 0, io.Discard); !errors.Is(err, contract.ErrStale) {
		t.Fatalf("infeasible offer still downloadable: %v", err)
	}
	c.PreviousSession, c.Session, c.Round = c.Session, "successor", 0
	next := check()
	if len(next.Directives) != 0 || len(next.Offers) != 1 || next.Offers[0].Digest == version.Digest {
		t.Fatal("rebind did not require a new staged version")
	}
	if err := stream(0); !errors.Is(err, contract.ErrStale) {
		t.Fatalf("retired version fetch: %v", err)
	}
	c.Staged = next.Offers
	f := testChoices(replica)
	f.OpenedAt = t0.Add(2 * time.Millisecond).UnixNano()
	f.Clock = c.Sample.At.UnixNano()
	jobCommandAt(t, replica, command.Request{Op: command.Cancel, First: j.ID}, nil, f)
	if len(check().Directives) != 0 {
		t.Fatal("start survived cancellation")
	}
	version = next.Offers[0]
	if err := stream(offset); !errors.Is(err, contract.ErrStale) {
		t.Fatalf("download survived withdrawal: %v", err)
	}
	t.Logf("streamed %d bytes, resumed at %d, %d ordered inputs", ad.Offers[0].Bytes, offset, files)
	checkPools(t, replica)
}

func replayWorkerRound(t *testing.T, e *executor, c contract.Checkin, stop func(*paged.Batch, *paged.Cursor) bool) (*executor, *execution) {
	t.Helper()
	ctx := t.Context()
	dir, saved := t.TempDir(), t.TempDir()
	base, err := e.data.Save(ctx, saved)
	must(t, err)
	snapshot, err := os.Open(filepath.Join(saved, "snapshot.bin"))
	must(t, err)
	r := testExecutor(t, dir)
	must(t, r.data.Install(ctx, snapshot))
	must(t, snapshot.Close())
	in, wire := captureAdmin(t, command.Request{Op: command.Checkin}, c)
	run, _, err := e.begin(ctx, in, bytes.NewReader(wire), workerChoices(e, 2), false)
	must(t, err)
	facts := finishCommand(t, run)
	checkDecision(t, in, wire, facts)
	must(t, run.publish(ctx, in, facts))
	interrupted := false
	replay, _, err := r.begin(ctx, in, bytes.NewReader(wire), facts, true)
	must(t, err)
	for !interrupted {
		_, done, err := r.data.StepIndexed(ctx, replay.binding, facts.Steps, func(b *paged.Batch, c *paged.Cursor) (bool, error) {
			done, err := replay.run(b, c)
			interrupted = stop(b, c)
			return done, err
		})
		must(t, err)
		if done || r.data.Current() != base {
			t.Fatal("published an interrupted round")
		}
	}
	replay.request.close()
	checkPools(t, r)
	must(t, r.data.Close())
	r = testExecutor(t, dir)
	replay, _, err = r.begin(ctx, in, bytes.NewReader(wire), facts, true)
	must(t, err)
	must(t, replay.publish(ctx, in, finishCommand(t, replay)))
	if replay.seal != run.seal || !reflect.DeepEqual(replay.receipt, run.receipt) {
		t.Fatal("restarted check-in diverged")
	}
	checkPools(t, r)
	return r, run
}

// With a full previous sample and full current upload, interrupt a
// follower after the decision but before its inventory write. Reopen from
// the same descriptor and compare the complete seal and acknowledgement.
func replayWorkerEvidence(t *testing.T, e *executor, c contract.Checkin, bulk contract.WorkerEvidence) {
	t.Helper()
	ctx := t.Context()
	c.Round++
	c.Sample.Sequence, c.Retry, c.Version = c.Round, false, "updated"
	elapsed := 5 * time.Second
	c.BuildTimes = []contract.BuildTime{{Index: 0, Build: &elapsed}}
	r, run := replayWorkerRound(t, e, c, func(_ *paged.Batch, cur *paged.Cursor) bool {
		return cur.Phase == custodyWrite
	})
	must(t, r.data.Read(ctx, func(v *paged.View) error {
		var m store.Machine
		ok, err := readWorkerRow(v, store.Machines, c.Machine, &m)
		if err != nil || !ok || m.Version != c.Version || !reflect.DeepEqual(&m.Inventory, bulk.Inventory) {
			t.Fatalf("lost registered inventory: %v", err)
		}
		var row placementSample
		if err := readWorkerJSON(v, workerKey(workerSample, c.Machine), &row); err != nil {
			return err
		}
		if err := attachInventory(v, &row.Report, nil); err != nil {
			return err
		}
		build := row.Report.Environments["active"].BuildElapsed
		if build == nil || *build != elapsed || row.Report.Round != c.Round || !slices.Equal(row.Report.Cached, bulk.Cached) {
			t.Fatal("lost latest sample or cache version")
		}
		return nil
	}))
	c.Retry = true
	if !checkinCommand(t, r, c, 3).Binding.Replayed {
		t.Fatal("lost committed receipt")
	}
	// The round names the request, so a changed reading replays it too.
	elapsed++
	if !checkinCommand(t, r, c, 3).Binding.Replayed || r.data.Current() != run.seal.Root {
		t.Fatal("changed measurement was not its round's decision after restart")
	}
	t.Logf("full evidence replayed across restart at the inventory write, %d steps", run.seal.Steps)
	checkPools(t, r)
}

func TestCheckinLargeOffers(t *testing.T) {
	t.Parallel()
	for _, count := range []int{2, 3} {
		t.Run(fmt.Sprint(count), func(t *testing.T) {
			e := newEnv(t)
			e.q.cfg.Variants = environment.Variants
			e.q.cfg.Planner = plan.New()
			c := workerRound(1)
			c.ControlBytes = contract.ControlBytes
			c.SetupPermits = count
			_, err := e.q.Checkin(t.Context(), c)
			must(t, err)
			for i := range count {
				s := spec("stage", fmt.Sprint(i), strings.Repeat("x", 2040<<10))
				s.Needs.CPUCores = 1
				s.Needs.MemoryGB = 1
				e.submit(s)
			}
			e.tick()
			r, _, _ := migrateCommands(t, e)
			checkinRoundProgress(t, forkProjection(t, r), c)
			if count == 2 {
				in, wire := captureAdmin(t, command.Request{Op: command.Checkin}, c)
				blocked, _, err := r.begin(t.Context(), in, bytes.NewReader(wire), workerChoices(r, 2), false)
				must(t, err)
				blocked.request.custodyBase.spillAllowed = func() error { return shared.ErrUnavailable }
				_, err = blocked.finishPrivate(t.Context())
				if !errors.Is(err, shared.ErrUnavailable) || r.data.Current() != blocked.binding.Base {
					t.Fatalf("unsupported spill: %v", err)
				}
			}
			// All headers fit the launch protocol separately. Together with
			// the reply and sample they exceed one private step.
			replica, run := replayWorkerRound(t, r, c, func(_ *paged.Batch, cursor *paged.Cursor) bool {
				// Two offers fill the log in one step after moving the
				// metadata into it. Three require a durable prefix.
				if count == 2 {
					return cursor.Phase == custodyWrite
				}
				if cursor.Phase != custodySpillLog {
					return false
				}
				var progress custodyProgress
				must(t, cursor.LoadProgram(&progress))
				return progress.Outputs != 0
			})
			var ad contract.CheckinReply
			must(t, replica.data.Read(t.Context(), func(v *paged.View) error {
				var err error
				ad, err = run.receipt.checkinReply(v, contract.CheckinBinding{Cluster: "test", Term: 2}, &run.seal.Root)
				return err
			}))
			if len(ad.Offers) != count {
				t.Fatalf("offers: %d", len(ad.Offers))
			}
			for _, offer := range ad.Offers {
				must(t, replica.streamLaunch(t.Context(), c.Machine, c.Session, c.Ledger, offer, 0, io.Discard))
			}
			c.Round++
			c.Staged = ad.Offers
			started := checkinCommand(t, replica, c, 2)
			for _, offer := range ad.Offers {
				if !slices.ContainsFunc(started.Directives, func(d contract.Directive) bool {
					return d.Action == contract.ActStart && d.Ref == offer.Ref && d.Permit != nil && d.Permit.Digest == offer.Digest
				}) {
					t.Fatalf("missing permit for %v", offer.Ref)
				}
			}
			c.Retry = true
			if reply := checkinCommand(t, replica, c, 3); !reply.Binding.Replayed || len(reply.Directives) != 0 {
				t.Fatal("repeated a start")
			}
			checkPools(t, replica)
		})
	}
}

type admittedRoundInput struct {
	io.ReaderAt
	once  sync.Once
	admit func()
}

func (r *admittedRoundInput) ReadAt(p []byte, offset int64) (int, error) {
	r.once.Do(r.admit)
	return r.ReaderAt.ReadAt(p, offset)
}

func checkinRoundProgress(t *testing.T, e *executor, c contract.Checkin) {
	t.Helper()
	ctx := t.Context()
	o := terminalOwner{clock: contract.SystemClock{}, exec: e, ctx: ctx, term: 2}
	f := workerChoices(e, o.term)
	other := workerRound(1)
	other.Machine = "unrelated"
	spec := spec("concurrent")
	spec.SubmissionKey = "concurrent-submit"
	type decision struct {
		in  command.Input
		raw []byte
	}
	inputs := make([]decision, 3)
	inputs[0].in, inputs[0].raw = captureAdmin(t, command.Request{Op: command.Checkin}, c)
	inputs[1].in, inputs[1].raw = captureAdmin(t, command.Request{Op: command.Submit}, spec)
	inputs[2].in, inputs[2].raw = captureAdmin(t, command.Request{Op: command.Checkin}, other)
	type result struct {
		candidate shared.Candidate
		root      paged.Root
		err       error
	}
	var results [3]chan result
	admitted := make(chan struct{})
	queued := make(chan struct{}, 2)
	for i, input := range inputs {
		if i == 1 {
			select {
			case <-admitted:
			case r := <-results[0]:
				t.Fatalf("large round returned before reading its input: %v", r.err)
			}
		}
		results[i] = make(chan result, 1)
		go func() {
			var body io.ReaderAt = bytes.NewReader(input.raw)
			if i == 0 {
				body = &admittedRoundInput{ReaderAt: body, admit: func() {
					close(admitted)
					<-queued
					<-queued
				}}
			} else {
				queued <- struct{}{}
			}
			src := io.NewSectionReader(body, 0, int64(len(input.raw)))
			candidate, root, err := o.Decide(ctx, 2, input.in, src, f, false, nil)
			results[i] <- result{candidate, root, err}
		}()
	}
	large, submit, checkin := <-results[0], <-results[1], <-results[2]
	for _, r := range []result{large, submit, checkin} {
		must(t, r.err)
	}
	if min(submit.root.Index, checkin.root.Index) != large.root.Index+1 ||
		max(submit.root.Index, checkin.root.Index) != large.root.Index+2 {
		t.Fatalf("queued commands did not commit after the large round: %d, %d, %d", large.root.Index, submit.root.Index, checkin.root.Index)
	}
	t.Logf("large round prepare %v, apply %v, concurrent submit wait %v, unrelated check-in wait %v",
		large.candidate.Timing.Prepare, large.candidate.Timing.Apply, submit.candidate.Timing.Wait, checkin.candidate.Timing.Wait)
}

func TestCheckinDecisionReadsFullStep(t *testing.T) {
	t.Parallel()
	env := newEnv(t)
	// A valid policy with a large comment uses the entire decision meter.
	// The first check-in still needs to record its sample, reply and receipt.
	policy := "version: 1\n#" + strings.Repeat("x", (paged.StepPages-2)*paged.PageSize)
	_, err := env.q.SetPolicy(t.Context(), []byte(policy), 0)
	must(t, err)
	e, _, _ := migrateCommands(t, env)
	c := workerRound(1)
	replica, _ := replayWorkerRound(t, e, c, func(b *paged.Batch, cursor *paged.Cursor) bool {
		if cursor.Phase != custodySpillLog {
			return false
		}
		var progress custodyProgress
		must(t, cursor.LoadProgram(&progress))
		if b.RemainingPages() != 0 || progress.Outputs != 0 {
			t.Fatalf("spill initialization used %d spare pages and wrote %d log pages", b.RemainingPages(), progress.Outputs)
		}
		return true
	})
	if reply := checkinCommand(t, replica, c, 2); !reply.Binding.Replayed {
		t.Fatal("lost receipt for the resumed spill")
	}
}

func TestCommandWorkerEvidence(t *testing.T) {
	t.Parallel()
	t.Run("older disk reading in later round", func(t *testing.T) {
		e := testExecutor(t, t.TempDir())
		commandBase(t, e)
		c := workerRound(1)
		c.Sample.DiskAt = t0
		c.Sample.Disk = []contract.DiskVolume{{
			ID: "both", StateRoot: true, CacheRoot: true, TotalBytes: 100 << 30, FreeBytes: 50 << 30,
			Writes: []contract.PendingWrite{{ID: 1, Peak: 5, Remaining: 5}},
		}}
		checkinCommand(t, e, c, 3)
		c.Round++
		c.Sample.DiskAt = t0.Add(-time.Second)
		c.Sample.Disk[0].Writes = nil
		checkinCommand(t, e, c, 3)
		must(t, e.data.Read(t.Context(), func(v *paged.View) error {
			var row placementSample
			if err := readWorkerJSON(v, workerKey(workerSample, c.Machine), &row); err != nil {
				return err
			}
			s := row.Report.Sample
			if row.Report.Round != c.Round || !s.DiskStale || !s.DiskAt.Equal(t0) || len(s.Disk) != 1 || len(s.Disk[0].Writes) != 1 {
				t.Fatal("later round lost the newer disk receipt")
			}
			return nil
		}))
	})

	for _, field := range []string{"cache", "inventory"} {
		t.Run("maximum "+field, func(t *testing.T) {
			e := testExecutor(t, t.TempDir())
			commandBase(t, e)
			c := workerRound(1)
			c.ControlBytes = contract.ControlBytes
			c.Environments = map[string]contract.EnvironmentPreparation{"active": {State: contract.EnvironmentBuilding}}
			bulk := c.DetachEvidence()
			for i, size := range []int{1985704, contract.WorkerEvidenceLimit} {
				if field == "cache" {
					bulk.Cached = []string{""}
				} else {
					bulk.Inventory.ToolsAsked = []string{""}
				}
				raw, err := json.Marshal(bulk)
				must(t, err)
				padding := strings.Repeat("v", size-len(raw))
				if field == "cache" {
					bulk.Cached[0] = padding
				} else {
					bulk.Inventory.ToolsAsked[0] = padding
				}
				raw, err = json.Marshal(bulk)
				must(t, err)
				if len(raw) != size {
					t.Fatal("wrong input length")
				}
				version := contract.VersionOf(raw)
				_, _, err = workerCommand(t, e, command.WorkerInventory, bulk, 2)
				must(t, err)
				c.Evidence = &version
				for n := range 2 {
					c.Round = uint64(1 + i*2 + n)
					c.Sample.Sequence = c.Round
					c.Retry = false
					r := checkinCommand(t, e, c, 2)
					if r.Binding.Replayed || !r.CustodyProofs {
						t.Fatal("fresh round was not reconciled")
					}
					before := e.data.Current()
					c.Retry = true
					again := checkinCommand(t, e, c, 2)
					if !again.Binding.Replayed || e.data.Current() != before {
						t.Fatal("retry changed state")
					}
				}
				heartbeat, err := json.Marshal(c)
				must(t, err)
				t.Logf("published %d bytes, checked in twice and retried each with %d bytes", len(raw), len(heartbeat))
			}
			replayWorkerEvidence(t, e, c, bulk)
			checkPools(t, e)
		})
	}
	e := newEnv(t)
	e.q.cfg.Variants = environment.Variants
	c := workerRound(1)
	c.ControlBytes = contract.ControlBytes
	_, err := e.q.Checkin(t.Context(), c)
	must(t, err)
	j := e.submit(spec("stage"))
	e.tick()
	r, _, _ := migrateCommands(t, e)
	ad := checkinCommand(t, r, c, 2)
	if len(ad.Offers) != 1 {
		t.Fatal("no advertisement")
	}
	c.Round++
	c.Staged = ad.Offers
	reply := checkinCommand(t, r, c, 2)
	start := find(reply, contract.ActStart)
	if start == nil || start.Ref.Job != j.ID {
		t.Fatal("no offer")
	}
	c.Round++
	c.Attempts = []contract.AttemptReport{running(start.Ref)}
	checkinCommand(t, r, c, 2)
	c.Round++
	c.Attempts[0].Phase = contract.PhaseReleased
	c.Inventory.ToolsAsked = []string{strings.Repeat("tool", 24000)}
	c.Cached = []string{strings.Repeat("cache", 30000)}
	before := r.data.Current()
	if _, _, err := workerCommand(t, r, command.Checkin, c, 2); !errors.Is(err, command.ErrLimit) || r.data.Current() != before {
		t.Fatalf("oversized heartbeat changed the root: %v", err)
	}
	bulk := c.DetachEvidence()
	raw, err := json.Marshal(bulk)
	must(t, err)
	version := contract.VersionOf(raw)
	c.Evidence = &version
	if _, _, err := workerCommand(t, r, command.Checkin, c, 2); !errors.Is(err, command.ErrConflict) {
		t.Fatalf("accepted an unpublished version: %v", err)
	}
	c.Evidence = nil
	c.Incomplete, c.LedgerComplete = true, false
	incomplete := checkinCommand(t, r, c, 2)
	if len(incomplete.ReleaseAcks)+len(incomplete.Directives)+len(incomplete.Offers) != 0 {
		t.Fatal("incomplete report changed custody")
	}
	saved, _, err := workerCommand(t, r, command.WorkerInventory, bulk, 2)
	must(t, err)
	var got contract.WorkerVersion
	must(t, json.Unmarshal(saved.Result, &got))
	if got != version {
		t.Fatal("lost inventory bytes")
	}
	must(t, r.data.Read(t.Context(), func(v *paged.View) error {
		var grant store.PagedAttempt
		_, err := pagedRow(v, store.Attempts, store.AttemptID(start.Ref), &grant)
		if err != nil || !grant.Live() || !grant.Reported {
			t.Fatalf("upload or incomplete report freed a live attempt: %+v %v", grant, err)
		}
		var sample placementSample
		if err := readJSON(v, workerKey(workerSample, c.Machine), &sample); err != nil {
			return err
		}
		// Placement keeps the session's last verified ledger with this
		// round's own sample until the new evidence binds.
		if sample.Report.Round != c.Round || sample.Report.Sample.MemoryStale || !sample.Report.Incomplete ||
			!sample.Report.LedgerComplete || len(sample.Report.Attempts) != 1 {
			t.Fatalf("the upload refreshed placement or the round lost the verified ledger: %+v", sample.Report)
		}
		return nil
	}))
	c.Round++
	c.Incomplete, c.LedgerComplete = false, true
	c.Evidence = &version
	fresh := checkinCommand(t, r, c, 2)
	if !slices.Equal(fresh.ReleaseAcks, []contract.AttemptRef{start.Ref}) {
		t.Fatal("fresh binding lost the exact release")
	}
	c.Round++
	c.Evidence = nil
	checkinCommand(t, r, c, 2)
	c.Round, c.Session, c.PreviousSession = 1, "successor", c.Session
	c.Evidence = &version
	if _, _, err := workerCommand(t, r, command.Checkin, c, 2); err == nil {
		t.Fatal("imported predecessor evidence")
	}
	checkPools(t, r)
}

// Select and prepare a timer, then stall the owner while the next worker
// round arrives. A fresh delivery protects the live grant past the frozen
// round's first window. Once contact ends, the timer and exact release survive
// a restart.
func TestCommandContactDuringLoss(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.q.cfg.Variants = environment.Variants
	j := e.submit(spec("run"))
	c := workerRound(1)
	a := e.start(c.Machine, c.Session)
	c.Attempts = []contract.AttemptReport{running(a)}
	_, err := e.q.Checkin(t.Context(), c)
	must(t, err)
	r, _, _ := migrateCommands(t, e)
	var row uint64
	must(t, r.data.Read(t.Context(), func(v *paged.View) error {
		key, err := store.PagedData(v, store.Machines, c.Machine)
		row = key.Seq
		return err
	}))
	e.clock.Advance(machineLossGrace)
	var due command.Event
	selectLoss := func() error {
		return e.q.admitLoss(c.Machine, row, func(next command.Event) error { due = next; return nil })
	}
	must(t, selectLoss())
	prepare := func() (*execution, command.Input, command.Facts) {
		t.Helper()
		in, err := due.Input()
		must(t, err)
		f := testChoices(r)
		f.Clock, f.OpenedAt = e.clock.Now().UnixNano(), t0.UnixNano()
		x, _, err := r.begin(t.Context(), in, bytes.NewReader(nil), f, false)
		must(t, err)
		return x, in, finishCommand(t, x)
	}
	_, _, _ = prepare()
	arrived := e.q.noteRound(c)
	if err := selectLoss(); !errors.Is(err, command.ErrConflict) {
		t.Fatalf("first contact missed proposal admission: %v", err)
	}
	e.clock.Advance(machineLossGrace / 2)
	retry := c
	retry.Retry, retry.DeliverySession, retry.DeliveryNumber = true, c.Session, 1
	if !e.q.noteRound(retry).Equal(arrived) {
		t.Fatal("fresh delivery changed the frozen report's arrival")
	}
	e.clock.Advance(machineLossGrace / 2)
	if err := selectLoss(); !errors.Is(err, command.ErrConflict) {
		t.Fatalf("still receiving the worker's pending round: %v", err)
	}
	e.clock.Advance(machineLossGrace/2 - time.Millisecond)
	if !e.q.noteRound(retry).Equal(arrived) || !errors.Is(selectLoss(), command.ErrConflict) {
		t.Fatal("duplicate advanced or lost original contact")
	}
	e.clock.Advance(time.Millisecond)
	must(t, selectLoss())
	x, in, decision := prepare()
	must(t, e.q.admitLoss(c.Machine, row, func(event command.Event) error {
		if event != in.Event {
			return command.ErrConflict
		}
		return nil
	}))
	must(t, x.publish(t.Context(), in, decision))
	assert := func(expired, released bool, losses int) {
		t.Helper()
		must(t, r.data.Read(t.Context(), func(v *paged.View) error {
			var grant store.PagedAttempt
			_, err := pagedRow(v, store.Attempts, store.AttemptID(a), &grant)
			must(t, err)
			row, err := loadJob(v, j.ID)
			must(t, err)
			if (grant.ExpiredAt != nil) != expired || grant.Released != released || row.Losses != losses {
				t.Fatalf("expiry=%v release=%t losses=%d", grant.ExpiredAt, grant.Released, row.Losses)
			}
			var use store.Use
			found, err := pagedRow(v, store.Usage, j.Spec.Project, &use)
			must(t, err)
			if found != released || released && use.Seconds != (5*machineLossGrace/2).Seconds() {
				t.Fatalf("charge %+v, released=%t", use, released)
			}
			return nil
		}))
	}
	assert(true, false, 0)
	dir := t.TempDir()
	_, err = r.data.Save(t.Context(), dir)
	must(t, err)
	file, err := os.Open(filepath.Join(dir, "snapshot.bin"))
	must(t, err)
	r = testExecutor(t, t.TempDir())
	must(t, r.data.Install(t.Context(), file))
	must(t, file.Close())
	c.Attempts[0].Phase = contract.PhaseReleased
	c.Round++
	req, raw := captureAdmin(t, command.Request{Op: command.Checkin}, c)
	for _, duplicate := range []bool{false, true} {
		f := testChoices(r)
		f.Term = 3
		f.Clock, f.Arrival, f.OpenedAt = e.clock.Now().UnixNano(), e.clock.Now().UnixNano(), e.clock.Now().UnixNano()
		x, prior, err := r.begin(t.Context(), req, bytes.NewReader(raw), f, false)
		must(t, err)
		if (prior != nil) != duplicate {
			t.Fatal("release receipt was not stable")
		}
		if !duplicate {
			must(t, x.publish(t.Context(), req, finishCommand(t, x)))
		}
		assert(true, true, 1)
	}
	checkPools(t, r)
}

func TestCheckinDeliveryAfterCommit(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	c := workerRound(2)
	q := e.q
	q.contacts[c.Machine] = machineContact{session: c.Session, ledger: c.Ledger, round: c.Round, previous: []string{"retired"}}
	c.Retry, c.DeliverySession, c.DeliveryNumber = true, c.Session, 1
	arrived := q.noteRound(c)

	e.clock.Advance(machineLossGrace)
	// A replacement worker can be delivering its predecessor's frozen round
	// while waiting for the receipt it needs before it can send a new round.
	c.DeliverySession = "successor"
	if !q.noteRound(c).Equal(arrived) || !q.contacts[c.Machine].arrived.Equal(e.clock.Now()) {
		t.Fatal("a fresh delivery of the committed round did not prove contact")
	}
	last := e.clock.Now()
	e.clock.Advance(machineLossGrace)
	q.noteRound(c)
	c.DeliveryNumber++
	older := c
	older.Round--
	q.noteRound(older)
	retired := c
	retired.Session, retired.PreviousSession = "retired", c.Session
	q.noteRound(retired)
	wrongLedger := c
	wrongLedger.Ledger = "unrelated"
	q.noteRound(wrongLedger)
	if !q.contacts[c.Machine].arrived.Equal(last) {
		t.Fatal("duplicate, stale round, retired session or unrelated ledger extended contact")
	}
}

func TestCommandLaunchCacheLoss(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.q.cfg.Variants = environment.Variants
	s := spec("run")
	s.Needs.Platform = contract.Platform{Required: []string{"fake"}}
	s.Environment = contract.Environment{LockFile: "uv.lock", Python: "3.12", Files: map[string][]byte{"uv.lock": bytes.Repeat([]byte("x"), 85000), "pyproject.toml": []byte("y")}}
	variants, err := environment.Variants(s, nil)
	must(t, err)
	c := workerRound(1)
	c.ControlBytes = contract.ControlBytes
	c.Inventory.Kind.Platforms = []string{"cpu", "fake"}
	c.Inventory.Devices = []contract.Device{{ID: "fake:0", Platform: "fake", Selector: "0", MemoryBytes: 16 << 30}}
	c.Sample.Pools = append(c.Sample.Pools, contract.Pool{Name: "fake:0", CapacityBytes: 16 << 30, FreeBytes: 16 << 30})
	c.Ready = []string{variants[0].Environment.Key}
	_, err = e.q.Checkin(t.Context(), c)
	must(t, err)
	j := e.submit(s)
	e.tick()
	r, _, _ := migrateCommands(t, e)
	ad := checkinCommand(t, r, c, 2)
	if len(ad.Offers) != 1 || ad.Offers[0].Bytes < contract.ControlBytes || len(ad.Directives) != 0 {
		t.Fatalf("missing staged recipe: %+v", ad)
	}
	c.Round++
	c.Staged, c.Ready = ad.Offers, nil
	got := checkinCommand(t, r, c, 2)
	if len(got.Directives)+len(got.Offers) != 0 {
		t.Fatal("offered a cache-only grant after the recipe disappeared")
	}
	must(t, r.data.Read(t.Context(), func(v *paged.View) error {
		var a store.PagedAttempt
		found, err := pagedRow(v, store.Attempts, store.AttemptID(ad.Offers[0].Ref), &a)
		if err != nil || !found || a.Ref.Job != j.ID || !a.Released || !a.Unsent || a.Ledger != "" {
			t.Fatalf("withdrawal bound custody: %+v %v", a, err)
		}
		return nil
	}))
	checkPools(t, r)
}

// queueAuthority includes the file store callbacks and cold index reads
// wired directly by the node, in addition to the API and scheduler.
type queueAuthority interface {
	contract.FileSweep
	contract.Queue
	FileReused(context.Context, contract.FileRef) (bool, error)
	RecordStoreRefusal(machine, stage, remedy string, bytes uint64) error
	IndexedFile(sha string) (contract.FileRef, bool, error)
	OldestFiles() ([]contract.FileRef, error)
}

var _ queueAuthority = (*Queue)(nil)

func requestDigest(t *testing.T, method string, request any) [32]byte {
	t.Helper()
	data, err := json.Marshal(request)
	must(t, err)
	return sha256.Sum256(append([]byte(method+"/"), data...))
}

func workerRound(round uint64) contract.Checkin {
	inv := inventory
	return contract.Checkin{
		Machine: "worker", Session: "first", Ledger: "ledger", LedgerComplete: true, Round: round,
		Inventory: &inv, Sample: contract.Sample{At: t0, FreeCPUs: 8,
			Pools: []contract.Pool{{Name: "ram", CapacityBytes: inv.RAMBytes, FreeBytes: 30 << 30}}},
	}
}

// A returned member's check-in names the approved release, or no worker
// ever upgrades (12-14: every worker stayed on the old build).
func TestCommandCheckinNamesRelease(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	target := contract.ReleaseTarget{Version: "v7.0.1", URL: "https://releases.example/myce", SHA256: ref(2).SHA256}
	release, err := json.Marshal(contract.FleetRelease{Targets: map[string]contract.ReleaseTarget{"linux/amd64": target}})
	must(t, err)
	must(t, e.q.SetSetting(e.ctx, contract.SettingRelease, release))
	c := workerRound(1)
	c.Sample.At = e.clock.Now()
	_, err = e.q.Checkin(t.Context(), c)
	must(t, err)
	r, _, _ := migrateCommands(t, e)
	c.Round++
	if got := checkinCommand(t, r, c, 2).Release; got == nil || *got != target {
		t.Fatalf("release %+v, want %+v", got, target)
	}
}

// Carried evidence lives only within the session's bound contact in one
// term. After a sleep or loss, or in a new term, an incomplete round
// starts over unverified, and a host never reads as quiescent from it.
func TestCommandIncompleteRoundCarry(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	c := workerRound(1)
	_, err := e.q.Checkin(t.Context(), c)
	must(t, err)
	r, _, _ := migrateCommands(t, e)
	checkinCommand(t, r, c, 2)
	stored := func(x *executor, term uint64) (placementSample, *machine) {
		t.Helper()
		var row placementSample
		m := &machine{rec: store.Machine{ID: c.Machine, Session: c.Session, Ledger: c.Ledger}}
		must(t, x.data.Read(t.Context(), func(v *paged.View) error {
			if err := readJSON(v, workerKey(workerSample, c.Machine), &row); err != nil {
				return err
			}
			return m.restoreSample(v, term, false)
		}))
		return row, m
	}
	pending := func() contract.Checkin {
		c.Round++
		p := c
		p.DetachEvidence()
		p.Incomplete, p.LedgerComplete = true, false
		return p
	}
	checkinCommand(t, r, pending(), 2)
	if row, m := stored(r, 2); !row.Report.LedgerComplete || m.custodyIncomplete || !m.inFlight {
		t.Fatalf("same-session round lost the verified ledger or read as settled: %+v", row.Report)
	}
	next := planCopy(t, r)
	checkinCommand(t, next, pending(), 3)
	if row, _ := stored(next, 3); row.Term != 3 || row.Report.LedgerComplete {
		t.Fatal("a new term carried the previous term's evidence")
	}
	if _, _, err := workerCommand(t, r, command.Sleep, contract.SleepNotice{Machine: c.Machine, Session: c.Session}, 2); err != nil {
		t.Fatal(err)
	}
	checkinCommand(t, r, pending(), 2)
	if row, m := stored(r, 2); row.Report.LedgerComplete || !m.custodyIncomplete {
		t.Fatal("a round after sleep carried evidence from before it")
	}
}
