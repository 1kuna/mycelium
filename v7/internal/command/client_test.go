package command

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"mycelium/v7/cli"
	"mycelium/v7/client"
	"mycelium/v7/contract"
	"mycelium/v7/files"
)

// Send the clients' own wire bodies through admission, including both
// attempts of a Python cancellation whose first reply is unavailable.
func TestCommandHTTPRoutes(t *testing.T) {
	source, err := filepath.Abs("../../../clients/python/src")
	if err != nil {
		t.Fatal(err)
	}
	t.Chdir(t.TempDir())
	t.Setenv(contract.EnvJoin, "")
	t.Setenv(contract.EnvToken, "fixture")
	t.Setenv("MYCE_NOTIFY", "")
	seen := map[string]int{}
	pythonSeen := map[Op]int{}
	var mu sync.Mutex
	mux := http.NewServeMux()
	for route, want := range clientRoutes {
		mux.HandleFunc(route, func(w http.ResponseWriter, r *http.Request) {
			mu.Lock()
			defer mu.Unlock()
			// Observe exactly what the client serialized, before parsing.
			var original, spool bytes.Buffer
			r.Body = io.NopCloser(io.TeeReader(r.Body, &original))
			in, err := CaptureHTTP(&spool, r.Pattern, r, 7, "retry")
			fields := r.PathValue("id") + r.PathValue("project") + r.PathValue("name") + r.Header.Get(contract.HeaderCompletionTarget)
			if err != nil || in.Op != want || int64(original.Len()) != r.ContentLength || spool.String() != fields+"retry"+original.String() {
				t.Errorf("%s capture: got op %d, want %d: %v", route, in.Op, want, err)
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			var wire, restored bytes.Buffer
			if err := in.Encode(&wire, bytes.NewReader(spool.Bytes()), choices); err != nil {
				t.Error(err)
			}
			got, _, err := Decode(&restored, &wire)
			if err != nil || got != in || !bytes.Equal(restored.Bytes(), spool.Bytes()) {
				t.Errorf("%s recovery: %v", route, err)
			}
			if strings.HasPrefix(r.UserAgent(), "mycelium-python/") {
				pythonSeen[want]++
				if want == Cancel {
					if original.String() != "{}" {
						t.Errorf("Python cancel body: %q", original.String())
					}
					if pythonSeen[want] == 1 {
						http.Error(w, "{}", http.StatusServiceUnavailable)
						return
					}
				}
			} else {
				seen[route]++
				if want == Cancel && original.Len() != 0 {
					t.Error("Go cancellation has a body")
				}
			}
			if want == Cancel || want == CancelKey || want == WithdrawReplica {
				io.WriteString(w, `{"will_not_run":true,"release":"confirmed"}`)
				return
			}
			io.WriteString(w, `{"id":"job","state":"queued"}`)
		})
	}
	mux.HandleFunc(contract.RouteJob, func(w http.ResponseWriter, r *http.Request) {
		io.WriteString(w, `{"id":"job","state":"paused","pause_revision":2,"spec":{"project":"p"}}`)
	})
	srv := httptest.NewServer(mux)
	defer srv.Close()
	t.Setenv(contract.EnvQueue, srv.URL)
	if err := os.WriteFile("policy.yaml", []byte("tiers: [[production], ['*']]\n"), 0600); err != nil {
		t.Fatal(err)
	}
	for _, args := range [][]string{
		{"run", "--detach", "--", "true"}, {"run", "--notify", "hook", "--", "true"},
		{"cancel", "job"}, {"cancel", "--project", "p", "--key", "key"},
		{"pause", "job", "--reason", "<>&\x00"}, {"resume", "job"}, {"priority", "job", "--project", "p", "--priority", "urgent"},
		{"notify", "set", "hook", "--project", "p"}, {"notify", "attach", "job", "hook"},
		{"host", "off", "worker", "--reason", "service"},
		{"policy", "set", "policy.yaml", "--if-revision", "2"},
		{"parity", "add", "--project", "p", "--work", "extension:demo", "--kind", "cpu", "--evidence", "job"},
		{"parity", "remove", "--project", "p", "--work", "extension:demo", "--kind", "cpu"},
		{"extension", "init", "demo"}, {"extension", "add", "demo"},
	} {
		var stderr bytes.Buffer
		if code := cli.Main(args, strings.NewReader("https://example.org/hook\n"), io.Discard, &stderr); code != 0 {
			t.Fatalf("%q: %s", args, stderr.String())
		}
	}
	c, err := client.New(client.Config{Queue: srv.URL, Token: "fixture"})
	if err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	raw, err := json.Marshal(contract.WorkerEvidence{Machine: "worker", Session: "s", Ledger: "ledger"})
	if err != nil {
		t.Fatal(err)
	}
	_, evidence := c.PublishEvidence(ctx, raw)
	_, withdrawal := c.WithdrawReplica(ctx, "job")
	_, check := c.Checkin(ctx, contract.Checkin{Machine: "worker", Session: "s", Round: 1})
	_, checkpoint := c.PublishCheckpoint(ctx, contract.CheckpointPublication{Machine: "worker", Session: "s"})
	_, leave := c.Leave(ctx, "worker", true)
	complete := c.Complete(ctx, contract.AttemptResult{Machine: "worker", Session: "s", Success: true})
	resident := contract.PipelineWorker{Machine: "worker", Session: "s", Replica: contract.AttemptRef{Job: "resident", Attempt: 1}}
	_, pull := c.PullPipeline(ctx, contract.PipelinePull{PipelineWorker: resident, Ready: contract.PipelineReady{Protocol: 1, MaxItems: 1}})
	settle := c.SettlePipeline(ctx, contract.PipelineSettlement{PipelineWorker: resident, Ref: contract.AttemptRef{Job: "item", Attempt: 1}})
	logs := c.AppendLogs(ctx, contract.LogBatch{Machine: "worker", Session: "s", Chunks: []contract.LogChunk{{Text: "first\nsecond"}}})
	sleep := c.Sleep(ctx, contract.SleepNotice{Machine: "worker", Session: "s"})
	if err := errors.Join(evidence, withdrawal, check, checkpoint, leave, complete, pull, settle, logs, sleep); err != nil {
		t.Fatal(err)
	}

	runPython(t, source, srv.URL, `
job = {"name":"demo", "submission_key":"key"}
c.submit(job)
c.submit(job, notify="hook")
c.submit(job, replicas=2)
c.submit(job, replicas=2, queue_replicas=True)
c.pause("job",reason="<>&\u0000")
c.resume("job")
c.cancel("job")
c.withdraw_replica("job")
c.cancel_submission("p","key")
`)
	mu.Lock()
	defer mu.Unlock()
	for route, op := range clientRoutes {
		if op != Replicas && op != QueueReplicas && seen[route] == 0 {
			t.Errorf("missing Go request: %s", route)
		}
	}
	for _, op := range []Op{Submit, SubmitNotify, Replicas, QueueReplicas, Pause, Resume, CancelKey, Cancel, WithdrawReplica} {
		if pythonSeen[op] == 0 {
			t.Errorf("missing Python request: %d", op)
		}
	}
	if pythonSeen[Cancel] != 2 {
		t.Fatalf("Python cancel attempts: %d", pythonSeen[Cancel])
	}
}

func runPython(t *testing.T, source, url, script string) {
	t.Helper()
	program := `import sys
sys.path.insert(0,sys.argv[1])
from mycelium.client import Client
c=Client(sys.argv[2],token="fixture",timeout=10)
` + script
	out, err := exec.CommandContext(t.Context(), "python3", "-I", "-B", "-c", program, source, url).CombinedOutput()
	if err != nil {
		t.Fatalf("Python client: %v %s", err, out)
	}
}

// The store invokes these hooks synchronously. Keep one staged origin per
// request and encode that same spool inside each real file callback.
func TestCommandFileOrigins(t *testing.T) {
	var in Input
	var spool bytes.Buffer
	type pair struct{ origin, callback Op }
	seen := map[pair]int{}
	trace := func(facts Facts) Facts {
		var wire, restored bytes.Buffer
		if err := in.Encode(&wire, bytes.NewReader(spool.Bytes()), facts); err != nil {
			t.Errorf("file origin %d callback %d: %v", in.Op, facts.Callback, err)
			return Facts{}
		}
		got, f, err := Decode(&restored, &wire)
		if err != nil || got != in || f != facts || !bytes.Equal(restored.Bytes(), spool.Bytes()) {
			t.Errorf("file callback lost original input: %v", err)
		}
		seen[pair{in.Op, facts.Callback}]++
		return f
	}
	file := func(callback Op, ref contract.FileRef) {
		facts := choices
		facts.Callback, facts.UploadedBytes = callback, uint64(ref.SizeBytes)
		trace(facts)
	}
	hooks := []files.StoreOption{
		files.OnStored(func(ref contract.FileRef) error {
			file(FileStored, ref)
			return nil
		}),
		files.OnReused(func(_ context.Context, ref contract.FileRef) (bool, error) {
			if spool.String() != ref.SHA256 {
				t.Error("HEAD captured derived data")
			}
			file(FileReused, ref)
			return true, nil
		}),
		files.OnCapacityRefused(func(stage, remedy string, n uint64) {
			facts := choices
			if err := facts.SetRefusal(in.Op, 7, stage, remedy, n); err != nil {
				t.Errorf("unexpected refusal: %s %v", stage, err)
				return
			}
			replayed := trace(facts)
			req, err := replayed.RefusalRequest(in.Op, "queue")
			want := Request{Op: RecordStoreRefusal, First: "queue", Second: stage, Third: remedy, RefusedBytes: n}
			if err != nil || replayed.StoreMachine != 7 || req != want {
				t.Errorf("lost refusal: %+v want %+v: %v", req, want, err)
			}
		}),
	}
	store, err := files.OpenStore(t.TempDir(), 1, hooks...)
	if err != nil {
		t.Fatal(err)
	}
	full, err := files.OpenStore(t.TempDir(), ^uint64(0), hooks...)
	if err != nil {
		t.Fatal(err)
	}
	backend := store.Handler()
	refused := full.Handler()
	mux := http.NewServeMux()
	var mu sync.Mutex
	for _, route := range []string{contract.RouteUploads, contract.RouteBlob, contract.RouteResumeFile, contract.RoutePreflight, wheelRoute} {
		mux.HandleFunc(route, func(w http.ResponseWriter, r *http.Request) {
			mu.Lock()
			defer mu.Unlock()
			if route == contract.RouteUploads && r.Method == http.MethodHead {
				backend.ServeHTTP(w, r)
				return
			}
			spool.Reset()
			var original bytes.Buffer
			if route == contract.RoutePreflight {
				r.Body = io.NopCloser(io.TeeReader(r.Body, &original))
			}
			captured, err := CaptureHTTP(&spool, r.Pattern, r, 0, "")
			if err != nil {
				t.Error(err)
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			in = captured
			switch route {
			case contract.RoutePreflight:
				if in.Op != Preflight || original.Len() == 0 || !bytes.Equal(original.Bytes(), spool.Bytes()) {
					t.Error("preflight body changed")
				}
				r.Body = io.NopCloser(&original)
			case contract.RouteUploads:
				if r.Method == "POST" && spool.String() != r.Header.Get("Upload-Metadata")+r.Header.Get("Upload-Length") {
					t.Error("create metadata changed")
				}
				if r.Method == "PATCH" && spool.String() != strings.TrimPrefix(r.URL.Path, route)+r.Header.Get("Upload-Offset") {
					t.Error("PATCH metadata changed")
				}
			case wheelRoute:
				if in.Op != ProjectWheel || spool.String() != r.PathValue("scope")+r.PathValue("hash")+r.Header.Get("Content-Length") {
					t.Error("wheel metadata changed")
				}
			}
			if route == wheelRoute || route == contract.RoutePreflight || r.Header.Get("Upload-Length") == "1" {
				refused.ServeHTTP(w, r)
				return
			}
			backend.ServeHTTP(w, r)
		})
	}
	srv := httptest.NewServer(mux)
	defer srv.Close()
	c, err := client.New(client.Config{Queue: srv.URL, Token: "fixture"})
	if err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "input")
	if err := os.WriteFile(path, []byte("Go upload"), 0600); err != nil {
		t.Fatal(err)
	}
	ref, err := c.PutPath(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	var refusal *contract.APIError
	if _, err := c.PutProjectWheel(ctx, "p", path); !errors.As(err, &refusal) || refusal.Status != http.StatusInsufficientStorage {
		t.Fatalf("wheel: %v", err)
	}
	if err := c.Call(ctx, http.MethodHead, "/api/files/checkpoint/resume/"+ref.SHA256, nil, nil); err != nil {
		t.Fatal(err)
	}
	missing := contract.FileManifest{"missing": ref}
	err = c.Call(ctx, http.MethodPost, "/api/files/preflight", missing, nil)
	if !errors.As(err, &refusal) || refusal.Status != http.StatusInsufficientStorage {
		t.Fatalf("preflight: %v", err)
	}
	// The test server routes one-byte creates to the full store.
	if err := os.WriteFile(path, []byte("x"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := c.PutPath(ctx, path); !errors.As(err, &refusal) || refusal.Status != http.StatusInsufficientStorage {
		t.Fatalf("upload: %v", err)
	}
	runPython(t, "../../../clients/python/src", srv.URL, `
import tempfile, pathlib
with tempfile.TemporaryDirectory() as d:
    file=pathlib.Path(d)/"input"
    file.write_bytes(b"Python upload")
    c.upload_file(file)
    c.upload_file(file)
    file.write_bytes(b"")
    c.upload_file(file)
`)
	mu.Lock()
	defer mu.Unlock()
	for key, minimum := range map[pair]int{
		{UploadMetadata, FileStored}: 1, {AppendUpload, FileStored}: 2, {ProjectWheel, RecordStoreRefusal}: 1,
		{UploadMetadata, RecordStoreRefusal}: 1,
		{RenewBlob, FileReused}:              2, {RenewResume, FileReused}: 1, {Preflight, RecordStoreRefusal}: 1,
	} {
		if seen[key] < minimum {
			t.Errorf("missing file origin or callback: %+v", key)
		}
	}
}
