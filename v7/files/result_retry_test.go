//go:build darwin || linux

package files_test

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"mycelium/v7/api"
	"mycelium/v7/client"
	"mycelium/v7/contract"
	"mycelium/v7/dev"
	"mycelium/v7/files"
	"mycelium/v7/probe"
)

func TestSuccessfulResultRepairsDoubtfulCopy(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	const content = "verified result"
	ref := contract.FileRef{SHA256: fmt.Sprintf("%x", sha256.Sum256([]byte(content))), SizeBytes: int64(len(content))}
	root := t.TempDir()
	storeRoot := filepath.Join(root, "files")
	clock := contract.SystemClock{}
	const token = "fixture"
	node, err := dev.NewQueue(dev.QueueConfig{
		DB: filepath.Join(root, "queue", "queue.db"), FileStore: dev.FileStoreConfig{Root: storeRoot},
		Clock: clock, API: api.Options{Token: token},
	})
	check(err)
	queueDone := make(chan error, 1)
	go func() { queueDone <- node.Run(ctx) }()
	defer func() {
		cancel()
		check(<-queueDone)
		check(node.Close())
	}()

	spec := contract.Spec{Name: "produce result", Project: "fixture",
		Run:     contract.RunSpec{Command: []string{"sh", "-c", "printf 'verified result' > result"}},
		Outputs: map[string]string{"result": "results"}}
	consumer := contract.Spec{Name: "use result", Project: "fixture", SubmissionKey: "consume",
		Run: contract.RunSpec{Command: []string{"true"}}, Files: contract.FileManifest{"input": ref}}
	blob := filepath.Join(storeRoot, "blobs", ref.SHA256[:2], ref.SHA256)
	var damage sync.Once
	first := make(chan int, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method+" "+r.URL.Path == contract.RouteComplete {
			injected := false
			damage.Do(func() {
				injected = true
				data, err := os.ReadFile(blob)
				if err != nil || string(data) != content {
					t.Errorf("result before fault: %q, %v", data, err)
					return
				}
				if err := os.WriteFile(blob, []byte("wrong!!! bytes!"), 0600); err != nil {
					t.Error(err)
					return
				}
				files.MarkDoubtfulForTest(node.Blobs.(*files.Store), ref)
				_, err = node.Queue.Submit(r.Context(), contract.SubmitRequest{Spec: consumer})
				var refusal *contract.APIError
				if !errors.As(err, &refusal) || refusal.Code != contract.CodeFileStoreBusy || refusal.Status != http.StatusServiceUnavailable {
					t.Errorf("submission naming doubtful bytes: %v, want retryable file_store_busy", err)
				}
			})
			if injected {
				reply := httptest.NewRecorder()
				node.Handler.ServeHTTP(reply, r)
				first <- reply.Code
				for k, v := range reply.Header() {
					w.Header()[k] = v
				}
				w.WriteHeader(reply.Code)
				w.Write(reply.Body.Bytes())
				return
			}
		}
		node.Handler.ServeHTTP(w, r)
	}))
	defer server.Close()
	c, err := client.New(client.Config{Queue: server.URL, Token: token, HTTP: server.Client()})
	check(err)
	workerDone := make(chan error, 1)
	go func() {
		workerDone <- dev.RunWorker(ctx, dev.WorkerConfig{
			Node: contract.NodeConfig{Host: "worker", Roles: []string{"worker"}, Queue: server.URL, Role: "node",
				StateRoot: filepath.Join(root, "worker", "state"), CacheRoot: filepath.Join(root, "worker", "cache")},
			API: c, Transfer: files.NewTransfer(server.URL, token, server.Client()),
			Prober: probe.Fake(4, 8, nil), Clock: clock,
		})
	}()
	defer func() {
		cancel()
		if err := <-workerDone; err != nil && !errors.Is(err, context.Canceled) {
			t.Error(err)
		}
	}()
	job, err := c.Submit(ctx, spec, "")
	check(err)
	select {
	case status := <-first:
		if status != http.StatusServiceUnavailable {
			t.Fatalf("first Complete returned %d, want retryable 503", status)
		}
	case <-ctx.Done():
		t.Fatal("worker never sent Complete:", ctx.Err())
	}

	ticker := time.NewTicker(25 * time.Millisecond)
	defer ticker.Stop()
	for !job.State.Terminal() {
		select {
		case <-ticker.C:
			job, err = c.Job(ctx, job.ID, "")
			check(err)
		case <-ctx.Done():
			t.Fatal("repaired result was never accepted:", ctx.Err())
		}
	}
	if job.State != contract.StateSucceeded || job.Attempt != 1 || job.OutputRefs["result"] != ref {
		t.Fatalf("result was not accepted on the original attempt: %s, attempt %d, outputs %v", job.State, job.Attempt, job.OutputRefs)
	}
	data, err := os.ReadFile(blob)
	check(err)
	if string(data) != content {
		t.Fatalf("repaired output %q, want %q", data, content)
	}
	_, err = c.Submit(ctx, consumer, "")
	check(err)
}
