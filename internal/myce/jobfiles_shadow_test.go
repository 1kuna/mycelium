package myce

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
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
	store, err := jobfiles.OpenStore(q.files.root)
	if err != nil {
		t.Fatal(err)
	}
	q.deliveryPublish = func(j Job, previous *FileStore, dest string, progress func()) error {
		return publishOutputDelivery(j, previous, dest, progress)
	}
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

func TestScenarioJobFilesLegacyMarker(t *testing.T) {
	for _, layout := range []string{jobfiles.LegacyImplicit, jobfiles.LegacyLocalFirst} {
		t.Run(layout, func(t *testing.T) {
			root := t.TempDir()
			payload := []byte(`{"myce_checkpoint":{"generation":7},"value":42}`)
			name := "generation-7.json"
			path := filepath.Join(root, name)
			if err := os.WriteFile(path, payload, 0600); err != nil {
				t.Fatal(err)
			}
			ref, err := IdentifyFile(path)
			if err != nil {
				t.Fatal(err)
			}
			var previous FileCheckpoint
			if layout == jobfiles.LegacyLocalFirst {
				marker := checkpointGeneration{Protocol: localFirstProtocol,
					Checkpoint: FileCheckpoint{Generation: 7, Files: FileManifest{name: ref}}}
				data, err := json.Marshal(marker)
				if err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(filepath.Join(root, generationMarker), data, 0600); err != nil {
					t.Fatal(err)
				}
				_, previous, err = captureLegacyCheckpoint(t.Context(), root, t.TempDir(), layout)
			} else {
				_, previous, err = captureLegacyCheckpoint(t.Context(), root, t.TempDir(), layout)
			}
			if err != nil {
				t.Fatal(err)
			}
			candidate, err := jobfiles.ReadLegacy(t.Context(), root, layout, false)
			if err != nil {
				t.Fatal(err)
			}
			if candidate.Number != previous.Generation || !maps.Equal(candidate.Files, jobFileManifest(previous.Files)) {
				t.Fatal("legacy reader changed the accepted generation or its payload")
			}
			stage := t.TempDir()
			converted, err := jobfiles.ConvertLegacy(t.Context(), root, stage, layout, candidate)
			if err != nil {
				t.Fatal(err)
			}
			published, err := readFileGeneration(stage)
			if err != nil {
				t.Fatal(err)
			}
			if published.Generation != previous.Generation ||
				!maps.Equal(jobFileManifest(published.Files), converted.Files) {
				t.Fatal("worker reader did not recognize converted generation")
			}
		})
	}
}

func TestScenarioJobFilesBundle(t *testing.T) {
	q, clock := fixture(t)
	client := deliveryClient(t, q)
	xfer := jobFilesTransfer(client)
	_, ref := retentionUpload(t, client, "shared input")
	source := SharedInput{NAS: "data", Manifest: FileManifest{"tree/input": ref}}
	dir := t.TempDir()
	t.Cleanup(func() {
		if err := RemoveOwnedTree(dir); err != nil {
			t.Error(err)
		}
	})
	lockDir := filepath.Join(dir, "locks")
	downloads := 0
	shadow := jobfiles.BundleCache{
		Cache: jobfiles.Cache{Dir: dir, LockDir: lockDir, Now: clock.Now},
		Fetch: func(ctx context.Context, _ string, ref jobfiles.Ref, dest string) error {
			downloads++
			return xfer.Download(ctx, ref, dest, "")
		},
		Admit:        func(context.Context, jobfiles.Bundle, string) (func(), error) { return func() {}, nil },
		BeforeCommit: func(ctx context.Context) error { return ctx.Err() },
	}
	bundle := jobfiles.Bundle{Key: source.key(), Files: jobFileManifest(source.Manifest)}
	dest, release, err := shadow.AcquireBundle(t.Context(), bundle)
	if err != nil {
		t.Fatal(err)
	}
	release()
	again, release, err := shadow.AcquireBundle(t.Context(), bundle)
	if err != nil {
		t.Fatal(err)
	}
	release()
	if again != dest || downloads != 1 {
		t.Fatal("warm input bundle downloaded again")
	}
	previous := SharedInputCache{cache: EnvironmentCache{Root: dir, Limit: 1 << 20, Clock: clock}, Client: client}
	oldPath, err := previous.ensure(t.Context(), source, t.TempDir())
	if err != nil || oldPath != dest {
		t.Fatalf("predecessor could not open a staged bundle: %v", err)
	}
	if data, err := os.ReadFile(filepath.Join(dest, "tree", "input")); err != nil || string(data) != "shared input" {
		t.Fatalf("shared input bytes differ: %v", err)
	}
}

func TestScenarioJobFilesSweep(t *testing.T) {
	dir := t.TempDir()
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	for i, state := range []workerState{
		{Job: &Job{ID: "running", Attempt: 1}, Log: "running.log"},
		{PublishedAttempt: &Execution{ID: "published", Attempt: 1}},
	} {
		if err := saveWorkerJSON(dir, fmt.Sprintf("state-attempt-%d.json", i), state); err != nil {
			t.Fatal(err)
		}
	}
	custody, err := readWorkerFileCustody(dir)
	if err != nil {
		t.Fatal(err)
	}
	if !custody.Protects("running", "1") || !custody.Protects("running", ".1-launch") ||
		custody.Protects("running", "2") || custody.Protects("published", "1") || custody.Protects("absent", "1") {
		t.Fatal("worker state did not establish exact-attempt custody")
	}
	nowDue := jobfiles.Retention{Age: jobfiles.FinishedFilesRetention, FinishedAt: &now, Finished: true, HasFiles: true}.Deadline(now)
	removed := map[string]bool{}
	claim := func(name string, queueOwnsCopy bool) func(context.Context, bool) (func() error, func(), error) {
		return func(_ context.Context, published bool) (func() error, func(), error) {
			if !published && !queueOwnsCopy {
				return nil, nil, nil
			}
			return func() error { removed[name] = true; return nil }, func() {}, nil
		}
	}
	listed := []jobfiles.WorkerFile{
		{JobID: "running", Name: "1", Deadline: now, Claim: claim("running", true)},
		{LogPath: "running.log", Deadline: now, Claim: claim("log", true)},
		{JobID: "published", Name: "1", Deadline: now, Claim: claim("scratch", false)},
		{JobID: "published", Name: "1", Deadline: now, Checkpoint: true, Claim: claim("checkpoint", false)},
		{JobID: "published", Name: "output", Deadline: nowDue, Claim: claim("finished", true)},
	}
	if _, err := jobfiles.SweepWorker(t.Context(), nowDue.Add(-time.Second), listed, custody, 0); err != nil {
		t.Fatal(err)
	}
	if len(removed) != 1 || !removed["scratch"] {
		t.Fatalf("retention touched active, unique, or unexpired custody: %v", removed)
	}
	if _, err := jobfiles.SweepWorker(t.Context(), nowDue, listed, custody, 0); err != nil {
		t.Fatal(err)
	}
	if len(removed) != 2 || !removed["finished"] {
		t.Fatalf("finished file did not become eligible after three days: %v", removed)
	}
}

func TestScenarioJobFilesTrashCustody(t *testing.T) {
	dir := t.TempDir()
	store, err := jobfiles.OpenStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	stage := filepath.Join(dir, "source")
	if err := os.WriteFile(stage, []byte("accepted generation payload"), 0600); err != nil {
		t.Fatal(err)
	}
	identity, err := IdentifyFile(stage)
	if err != nil {
		t.Fatal(err)
	}
	ref := jobfiles.Ref(identity)
	if err := os.Rename(stage, filepath.Join(dir, "blobs", ref.SHA256)); err != nil {
		t.Fatal(err)
	}
	claims := 0
	replaceCustody := true
	sweep := jobfiles.LocalCollection{
		Store: store,
		Local: func(string) (bool, error) { return false, nil },
		Claim: func(_ context.Context, got jobfiles.Ref) (func(context.Context, os.FileInfo) (bool, error), func(), error) {
			if got != ref {
				return nil, nil, errors.New("collection lost the blob identity")
			}
			claims++
			checks := 0
			return func(context.Context, os.FileInfo) (bool, error) {
				checks++
				return checks == 1 || !replaceCustody, nil
			}, func() {}, nil
		},
	}
	if bytes, err := sweep.Retire(t.Context(), ref); err != nil || bytes != 0 || claims != 0 {
		t.Fatalf("collection acted without local volume authority: %v", err)
	}
	sweep.Local = func(string) (bool, error) { return true, nil }
	if bytes, err := sweep.Retire(t.Context(), ref); err != nil || bytes != 0 {
		t.Fatalf("collection did not restore newly referenced bytes: %v", err)
	}
	payload, err := store.Open(t.Context(), ref)
	if err != nil {
		t.Fatal(err)
	}
	if err := payload.Close(); err != nil {
		t.Fatal(err)
	}
	replaceCustody = false
	if removed, err := sweep.Retire(t.Context(), ref); err != nil || removed != uint64(ref.SizeBytes) {
		t.Fatalf("unreferenced blob was not reclaimed: %v", err)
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
