//go:build darwin || linux

package dev

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"mycelium/v7/api"
	"mycelium/v7/client"
	"mycelium/v7/contract"
	"mycelium/v7/files"
)

// uploadInSweep is the queue as the sweep sees it, with a client's upload and
// submit landing between the condemnation and the unlink.
type uploadInSweep struct {
	contract.Queue
	during func()
}

func (q *uploadInSweep) CondemnFiles(ctx context.Context, before time.Time) ([]contract.FileRef, error) {
	out, err := q.Queue.(contract.FileSweep).CondemnFiles(ctx, before)
	if q.during != nil && len(out) > 0 {
		q.during()
		q.during = nil
	}
	return out, err
}

func (q *uploadInSweep) FinishFileSweep(ctx context.Context, removed []contract.FileRef) error {
	return q.Queue.(contract.FileSweep).FinishFileSweep(ctx, removed)
}

// An import can index a digest whose bytes were already missing. Retention
// condemns it, a client uploads those bytes fresh and submits a job naming
// them, and then the sweep's removal runs. The queue must never accept an
// input the removal then unlinks: the racing submit is refused as retryable,
// and once the sweep ends, uploading again and resubmitting succeeds with the
// bytes in place.
func TestFreshUploadDuringSweepIsNeverUnlinkedUnderAnAcceptedJob(t *testing.T) {
	ctx := context.Background()
	clock := contract.NewFakeClock(time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC))
	n, err := NewQueue(QueueConfig{DB: filepath.Join(t.TempDir(), "queue.db"), Clock: clock, Retention: 72 * time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	defer n.Close()
	data := "an input imported without its bytes"
	sum := sha256.Sum256([]byte(data))
	ref := contract.FileRef{SHA256: hex.EncodeToString(sum[:]), SizeBytes: int64(len(data))}
	// The import's index row, with no bytes behind it.
	if err := n.Queue.FileStored(ctx, ref); err != nil {
		t.Fatal(err)
	}
	clock.Advance(73 * time.Hour)

	s := contract.Spec{Name: "t", Project: "p", Run: contract.RunSpec{Command: []string{"cat", "in"}},
		Files: contract.FileManifest{"in": ref}}
	var accepted []string
	submit := func() error {
		j, err := n.Queue.Submit(ctx, contract.SubmitRequest{Spec: s})
		if err == nil {
			accepted = append(accepted, j.ID)
		}
		return err
	}
	upload := func() {
		if err := n.Blobs.Put(ctx, strings.NewReader(data), ref); err != nil {
			t.Fatal(err)
		}
	}
	var racing error
	q := &uploadInSweep{Queue: n.Queue, during: func() { upload(); racing = submit() }}
	if err := files.Sweep(ctx, q, n.Blobs, 72*time.Hour, clock.Now()); err != nil {
		t.Fatal(err)
	}
	var api *contract.APIError
	if !errors.As(racing, &api) || api.Code != contract.CodeFileStoreBusy {
		t.Fatalf("submit racing the removal: %v", racing)
	}
	// The client's retry: the removal took the bytes, so it uploads again.
	if err := submit(); err == nil {
		t.Fatal("a submit after the removal was accepted without its bytes")
	}
	upload()
	if err := submit(); err != nil {
		t.Fatalf("submit after uploading again: %v", err)
	}
	if ok, _ := n.Blobs.Stat(ctx, ref); !ok || len(accepted) != 1 {
		t.Fatalf("accepted %v with the input present %v", accepted, ok)
	}
}

// A sender that finds its bytes already stored reuses them instead of
// uploading. Bytes stored long ago and held by nothing are what retention
// removes, so the reuse must start their age again: a sweep that runs
// between the upload and the commit naming them keeps them, and the commit
// is accepted.
func TestReusedBytesSurviveASweepBeforeTheyAreNamed(t *testing.T) {
	ctx := context.Background()
	clock := contract.NewFakeClock(time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC))
	dir := t.TempDir()
	n, err := NewQueue(QueueConfig{DB: filepath.Join(dir, "queue", "queue.db"), Clock: clock, Retention: 72 * time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	defer n.Close()
	srv := httptest.NewServer(n.HandlerWith(api.Options{Token: "t"}))
	defer srv.Close()
	tr := files.NewTransfer(srv.URL, "t", srv.Client())
	path := filepath.Join(dir, "out")
	if err := os.WriteFile(path, []byte("an output another attempt also wrote"), 0o600); err != nil {
		t.Fatal(err)
	}
	out, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer out.Close()
	ref, err := tr.Put(ctx, out)
	if err != nil {
		t.Fatal(err)
	}
	clock.Advance(73 * time.Hour)
	if again, err := tr.Put(ctx, out); err != nil || again != ref {
		t.Fatalf("reuse: %v %v", again, err)
	}
	if err := files.Sweep(ctx, n.Queue, n.Blobs, 72*time.Hour, clock.Now()); err != nil {
		t.Fatal(err)
	}
	s := contract.Spec{Name: "t", Project: "p", Run: contract.RunSpec{Command: []string{"cat", "in"}},
		Files: contract.FileManifest{"in": ref}}
	if _, err := n.Queue.Submit(ctx, contract.SubmitRequest{Spec: s}); err != nil {
		t.Fatalf("submit naming reused bytes after a sweep: %v", err)
	}
	if ok, _ := n.Blobs.Stat(ctx, ref); !ok {
		t.Fatal("the sweep removed reused bytes")
	}
}

func TestMixedBatchReuseSurvivesSweepAndQueueRestart(t *testing.T) {
	ctx := t.Context()
	clock := contract.NewFakeClock(time.Now())
	cfg := QueueConfig{DB: filepath.Join(t.TempDir(), "queue.db"), Clock: clock, Retention: 72 * time.Hour}
	put := func(n *QueueNode, data string) contract.FileRef {
		t.Helper()
		sum := sha256.Sum256([]byte(data))
		ref := contract.FileRef{SHA256: hex.EncodeToString(sum[:]), SizeBytes: int64(len(data))}
		if err := n.Blobs.Put(ctx, strings.NewReader(data), ref); err != nil {
			t.Fatal(err)
		}
		return ref
	}
	run := func() contract.FileManifest {
		n, err := NewQueue(cfg)
		if err != nil {
			t.Fatal(err)
		}
		defer n.Close()
		server := httptest.NewServer(n.HandlerWith(api.Options{Token: "fixture"}))
		defer server.Close()
		c, err := client.New(client.Config{Queue: server.URL, Token: "fixture", HTTP: server.Client()})
		if err != nil {
			t.Fatal(err)
		}
		first, second := put(n, "first reused"), put(n, "second reused")
		const body = "a new input"
		sum := sha256.Sum256([]byte(body))
		fresh := contract.FileRef{SHA256: hex.EncodeToString(sum[:]), SizeBytes: int64(len(body))}
		clock.Advance(73 * time.Hour)
		if got, err := c.ReuseFiles(ctx, []contract.FileRef{first, fresh, second}); err != nil || !slices.Equal(got, []contract.FileRef{first, second}) {
			t.Fatalf("mixed reuse returned %v, %v", got, err)
		}
		if err := files.Sweep(ctx, n.Queue, n.Blobs, cfg.Retention, clock.Now()); err != nil {
			t.Fatal(err)
		}
		put(n, body)
		return contract.FileManifest{"one": first, "two": second, "new": fresh}
	}
	manifest := run()
	n, err := NewQueue(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer n.Close()
	s := contract.Spec{Name: "t", Project: "p", Run: contract.RunSpec{Command: []string{"cat", "one", "two", "new"}}, Files: manifest}
	if _, err := n.Queue.Submit(ctx, contract.SubmitRequest{Spec: s}); err != nil {
		t.Fatalf("submit after reuse, sweep and restart: %v", err)
	}
}

// If unlink fails or the queue stops after condemning a file, its index
// must survive so the next process can retry the removal.
type failingRemoval struct {
	contract.Blobs
}

func (f failingRemoval) Remove(context.Context, contract.FileRef) error {
	return errors.New("temporary unlink failure")
}

func TestExpiredQueueFileIsReclaimedAfterFailedRemoval(t *testing.T) {
	ctx := context.Background()
	clock := contract.NewFakeClock(time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC))
	cfg := QueueConfig{DB: filepath.Join(t.TempDir(), "queue.db"), Clock: clock, Retention: 72 * time.Hour}
	n, err := NewQueue(cfg)
	if err != nil {
		t.Fatal(err)
	}
	data := "an old upload nobody claimed"
	sum := sha256.Sum256([]byte(data))
	ref := contract.FileRef{SHA256: hex.EncodeToString(sum[:]), SizeBytes: int64(len(data))}
	if err := n.Blobs.Put(ctx, strings.NewReader(data), ref); err != nil {
		n.Close()
		t.Fatal(err)
	}
	clock.Advance(73 * time.Hour)
	err = files.Sweep(ctx, n.Queue, failingRemoval{n.Blobs}, cfg.Retention, clock.Now())
	if closeErr := n.Close(); err == nil || closeErr != nil {
		t.Fatalf("interrupted sweep: %v, close: %v", err, closeErr)
	}
	n, err = NewQueue(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer n.Close()
	if err := files.Sweep(ctx, n.Queue, n.Blobs, cfg.Retention, clock.Now()); err != nil {
		t.Fatal(err)
	}
	if ok, err := n.Blobs.Stat(ctx, ref); ok || err != nil {
		t.Fatalf("expired bytes still present after the retry: present=%v, err=%v", ok, err)
	}
}
