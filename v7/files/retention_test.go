package files

import (
	"context"
	"errors"
	"net/http"
	"testing"
	"time"

	"mycelium/v7/contract"
)

func TestRetentionRemovesOldUnreferencedAndKeepsLiveInputs(t *testing.T) {
	ctx := context.Background()
	clock := contract.NewFakeClock(time.Now())
	q := newFakeQueue(clock)
	side := newQueueSide(t, OnStored(q.stored))
	dir := t.TempDir()
	writeFile(t, dir+"/orphan", []byte("never submitted"))
	writeFile(t, dir+"/input", []byte("a live job's input"))
	orphan, err := putPath(ctx, side.t, dir+"/orphan")
	if err != nil {
		t.Fatal(err)
	}
	input, err := putPath(ctx, side.t, dir+"/input")
	if err != nil {
		t.Fatal(err)
	}
	if err := q.submit(ctx, side.store, input); err != nil {
		t.Fatal(err)
	}

	clock.Advance(71 * time.Hour)
	if err := Sweep(ctx, q, side.store, 72*time.Hour, clock.Now()); err != nil {
		t.Fatal(err)
	}
	if ok, _ := side.store.Stat(ctx, orphan); !ok {
		t.Fatal("removed inside retention")
	}

	clock.Advance(2 * time.Hour) // 73 hours
	if err := Sweep(ctx, q, side.store, 72*time.Hour, clock.Now()); err != nil {
		t.Fatal(err)
	}
	if ok, _ := side.store.Stat(ctx, orphan); ok {
		t.Fatal("a 73-hour-old unreferenced file stayed")
	}
	if ok, _ := side.store.Stat(ctx, input); !ok {
		t.Fatal("a live job's input went")
	}
	var api *contract.APIError
	if err := side.t.Get(ctx, orphan, dir+"/fetched"); !errors.As(err, &api) || api.Status != http.StatusGone || api.Code != contract.CodeResultExpired {
		t.Fatalf("expired fetch: %v", err)
	}
	// Removed bytes stay known as expired, apart from bytes never stored,
	// until an upload places them again.
	if gone, err := side.store.Expired(ctx, orphan); !gone || err != nil {
		t.Fatalf("removed bytes expired %v %v", gone, err)
	}
	if gone, _ := side.store.Expired(ctx, refOf([]byte("never stored"))); gone {
		t.Fatal("bytes never stored reported expired")
	}
	if _, err := putPath(ctx, side.t, dir+"/orphan"); err != nil {
		t.Fatal(err)
	}
	if gone, _ := side.store.Expired(ctx, orphan); gone {
		t.Fatal("bytes uploaded again still reported expired")
	}
	if err := Sweep(ctx, q, side.store, 0, clock.Now()); err != nil {
		t.Fatal(err)
	}
}

func TestSubmitRacingCondemnationIsRefusedAsRetryable(t *testing.T) {
	ctx := context.Background()
	clock := contract.NewFakeClock(time.Now())
	q := newFakeQueue(clock)
	side := newQueueSide(t, OnStored(q.stored))
	path := t.TempDir() + "/input"
	writeFile(t, path, []byte("uploaded long before its submit"))
	ref, err := putPath(ctx, side.t, path)
	if err != nil {
		t.Fatal(err)
	}
	clock.Advance(73 * time.Hour)

	// The retention pass condemns the file; its bytes are not gone yet when
	// the submit arrives.
	condemned, _ := q.CondemnFiles(ctx, clock.Now().Add(-72*time.Hour))
	if len(condemned) != 1 {
		t.Fatalf("condemned %v", condemned)
	}
	var api *contract.APIError
	if err := q.submit(ctx, side.store, ref); !errors.As(err, &api) || !retryable(err) {
		t.Fatalf("racing submit: %v", err)
	}
	// Re-uploading while the condemned bytes still exist confirms them but
	// does not revive them: the removal is still owed.
	if _, err := putPath(ctx, side.t, path); err != nil {
		t.Fatal(err)
	}
	if err := q.submit(ctx, side.store, ref); err == nil {
		t.Fatal("a condemned file was revived by a dedup")
	}
	for _, r := range condemned {
		if err := side.store.Remove(ctx, r); err != nil {
			t.Fatal(err)
		}
	}
	q.CondemnFiles(ctx, time.Time{}) // what Sweep does once its removals are done
	// The client's retry uploads the bytes again, and the submit fits.
	if _, err := putPath(ctx, side.t, path); err != nil {
		t.Fatal(err)
	}
	if err := q.submit(ctx, side.store, ref); err != nil {
		t.Fatalf("submit after re-upload: %v", err)
	}
	if ok, _ := side.store.Stat(ctx, ref); !ok {
		t.Fatal("re-uploaded bytes are missing")
	}
}

func eventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	for deadline := time.Now().Add(5 * time.Second); !cond(); time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
	}
}
