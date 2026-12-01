package myce

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"sync"
	"testing"
	"time"

	"mycelium/internal/jobfiles"
	"mycelium/internal/scenario"
)

func TestScenarioJobFilesWorkerResult(t *testing.T) {
	inline := jobfiles.ResultTransfer{Exited: true,
		Fence: func(context.Context, jobfiles.Attempt) error { return nil }}
	if files, err := inline.Publish(t.Context()); err != nil || len(files) != 0 {
		t.Fatalf("an inline attempt without a working directory has no files to publish: %v", err)
	}
	q, _ := fixture(t)
	j := deliveryAssignment(t, q)
	client := deliveryClient(t, q)
	transfer := jobFilesTransfer(client)
	workdir, publication := t.TempDir(), t.TempDir()
	ctx := withFileStoreAttempt(t.Context(), *j)
	receipt := result(j, true)
	xfer := jobfiles.ResultTransfer{
		Directory: publication,
		Record: jobfiles.ResultRecord{
			Owner: jobfiles.Attempt{ID: j.ID, Attempt: j.Attempt, Machine: j.Machine, Session: j.Session},
			Queue: client.URL, Workdir: workdir, Outputs: j.Spec.Outputs,
		},
		Reserve: func(context.Context, string, int64) (func(), error) { return func() {}, nil },
		Fence:   func(ctx context.Context, _ jobfiles.Attempt) error { return q.checkFileStoreAttempt(ctx) },
		Prepare: func(ctx context.Context, files, pending jobfiles.Manifest) error {
			receipt.OutputRefs = make(FileManifest, len(files))
			for name, ref := range files {
				receipt.OutputRefs[name] = FileRef(ref)
			}
			return client.Call(ctx, http.MethodPost, "/api/files/result", receipt, nil)
		},
		Upload: func(ctx context.Context, ref jobfiles.Ref, f *os.File) error {
			return transfer.Send(ctx, f, ref, attemptOutputUploadPurpose)
		},
	}
	if _, err := xfer.Publish(ctx); err == nil {
		t.Fatal("worker allowed publication before process exit")
	}
	command := exec.CommandContext(ctx, "/bin/sh", "-c", "printf 'finished result' > out.txt")
	command.Dir = workdir
	if err := command.Run(); err != nil {
		t.Fatal(err)
	}
	xfer.Exited = true
	missing := xfer
	missing.Record.Outputs = map[string]string{"absent.txt": "results"}
	missing.Directory = t.TempDir()
	var manifestErr *jobfiles.ResultManifestError
	if _, err := missing.Publish(ctx); !errors.As(err, &manifestErr) {
		t.Fatalf("missing command output must settle the attempt: %v", err)
	}
	files, err := xfer.Publish(ctx)
	if err != nil || len(files) != 1 {
		t.Fatalf("publish exact-attempt output: %v", err)
	}
	if err := client.Call(ctx, http.MethodPost, "/api/workers/complete", receipt, nil); err != nil {
		t.Fatal(err)
	}
	xfer.Upload = func(context.Context, jobfiles.Ref, *os.File) error {
		return errors.New("resumed publication tried to upload acknowledged bytes")
	}
	if _, err := xfer.Publish(ctx); err != nil {
		t.Fatalf("resume the publication journal: %v", err)
	}
	awaitDeliveryState(t, q, j.ID, "verified")
	delivered := filepath.Join(q.deliveryRoot, "results", j.ID, strconv.Itoa(j.Attempt), "out.txt")
	if data, err := os.ReadFile(delivered); err != nil || string(data) != "finished result" {
		t.Fatalf("delivered output differs: %v", err)
	}
}

func TestScenarioJobFilesStageInParallel(t *testing.T) {
	root := t.TempDir()
	q, err := Open(filepath.Join(root, "queue.db"), filepath.Join(root, "checkpoints"), RealClock{},
		WithFileStore(filepath.Join(root, "queue-files"), 1<<30, true))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := q.Close(); err != nil {
			t.Error(err)
		}
	})
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	firstData, secondData := "delayed input", "independent input"
	makeInput := func(name, contents string) (string, FileRef) {
		t.Helper()
		path := filepath.Join(root, name)
		if err := os.WriteFile(path, []byte(contents), 0600); err != nil {
			t.Fatal(err)
		}
		ref, err := IdentifyFile(path)
		if err != nil {
			t.Fatal(err)
		}
		return path, ref
	}
	firstPath, first := makeInput("source-1", firstData)
	secondPath, second := makeInput("source-2", secondData)
	firstStarted, releaseFirst := make(chan struct{}), make(chan struct{})
	var announceFirst sync.Once
	api := API{Queue: q, Token: scenario.Token}.Handler()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet && r.URL.Path == "/api/files/blobs/"+first.SHA256 {
			announceFirst.Do(func() { close(firstStarted) })
			select {
			case <-releaseFirst:
			case <-r.Context().Done():
				return
			}
		}
		api.ServeHTTP(w, r)
	}))
	t.Cleanup(server.Close)
	release := func() {
		select {
		case <-releaseFirst:
		default:
			close(releaseFirst)
		}
	}
	defer release()
	client := Client{URL: server.URL, Token: scenario.Token, HTTP: server.Client()}
	if err := client.UploadFile(ctx, firstPath, first); err != nil {
		t.Fatal(err)
	}
	if err := client.UploadFile(ctx, secondPath, second); err != nil {
		t.Fatal(err)
	}
	clock := RealClock{}
	budget := newWorkerDiskBudget(clock, func(string) (DiskReading, error) {
		return DiskReading{Volume: "fixture", TotalBytes: 100 << 30, FreeBytes: 80 << 30}, nil
	})
	cache := FileCache{Root: filepath.Join(root, "worker-cache"), Clock: clock, Limit: 1 << 20, Client: client, budget: budget}
	stage := func(attempt string, ref FileRef, expected string) <-chan error {
		finished := make(chan error, 1)
		go func() {
			dest := filepath.Join(root, attempt, "input")
			if err := cache.copyTo(ctx, ref, dest); err != nil {
				finished <- err
				return
			}
			data, err := os.ReadFile(dest)
			if err == nil && string(data) != expected {
				err = fmt.Errorf("attempt %s received different input bytes", attempt)
			}
			finished <- err
		}()
		return finished
	}
	delayed := stage("attempt-1", first, firstData)
	select {
	case <-firstStarted:
	case err := <-delayed:
		t.Fatalf("first attempt finished before the download was released: %v", err)
	case <-ctx.Done():
		t.Fatal("first attempt did not start downloading")
	}
	select {
	case err := <-stage("attempt-2", second, secondData):
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal("the second attempt waited for the first download")
	}
	release()
	select {
	case err := <-delayed:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal("first attempt did not finish after its download was released")
	}
}
