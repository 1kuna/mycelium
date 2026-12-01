package myce

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"maps"
	"path/filepath"
	"testing"
	"time"
)

func legacyInputClaimField() string {
	return fieldPrefix("state") + base64.RawURLEncoding.EncodeToString([]byte("file_input_claims"))
}

func TestQueueInputClaimRowsSurviveReopen(t *testing.T) {
	root := t.TempDir()
	path := filepath.Join(root, "queue.db")
	clock := &fakeClock{now: time.Date(2026, 11, 22, 0, 0, 0, 0, time.UTC)}
	open := func(writeRows bool) (*Queue, error) {
		return Open(path, root, clock, func(q *Queue) { q.inputClaimRows = writeRows })
	}
	q, err := open(true)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if q != nil {
			_ = q.Close()
		}
	})
	if err := q.update(func() error { seedRetainedInputClaims(q, 64); return nil }); err != nil {
		t.Fatal(err)
	}
	want := maps.Clone(q.s.FileInputClaims)
	assertRows := func(wantRows bool) {
		t.Helper()
		var rowCount, legacyCount int
		if err := q.db.QueryRow(`SELECT COUNT(*) FILTER (WHERE key GLOB ?), COUNT(*) FILTER (WHERE key=?) FROM queue_state`, inputClaimRowPrefix+"*", legacyInputClaimField()).Scan(&rowCount, &legacyCount); err != nil {
			t.Fatal(err)
		}
		if wantRows && (rowCount != len(want) || legacyCount != 0) || !wantRows && (rowCount != 0 || legacyCount != 1) {
			t.Fatalf("wrong claim layout: rows=%d legacy=%d want rows=%t", rowCount, legacyCount, wantRows)
		}
		data, err := readQueueState(q.db, normalizedQueueMarker)
		if err != nil {
			t.Fatal(err)
		}
		var disk state
		if err := json.Unmarshal(data, &disk); err != nil {
			t.Fatal(err)
		}
		published, err := readGet(q.publishedReads.Load().root, "state").decode("state")
		if err != nil {
			t.Fatal(err)
		}
		for _, actual := range []map[string]FileInputClaim{q.s.FileInputClaims, disk.FileInputClaims, published.(*state).FileInputClaims} {
			if !maps.EqualFunc(actual, want, FileInputClaim.equal) {
				t.Fatal("live, durable and published claim receipts differ")
			}
		}
	}
	assertRows(true)
	if err := q.Close(); err != nil {
		t.Fatal(err)
	}
	q, err = open(true)
	if err != nil {
		t.Fatal(err)
	}
	assertRows(true)
	pinned := q.publishedReads.Load()
	old := want[rootFixtureClaim]
	if err := q.update(func() error { q.forgetFileInputClaims(old.File.SHA256, clock.Now()); return nil }); err != nil {
		t.Fatal(err)
	}
	delete(want, old.ID)
	added, err := q.claimFileInput(t.Context(), Spec{Project: old.Project, Class: old.Class}, old.File)
	if err != nil || added.ID == old.ID {
		t.Fatalf("fresh claim after deletion: %v", err)
	}
	want[added.ID] = added
	assertRows(true)
	claimContext := context.WithValue(t.Context(), fileInputClaimKey{}, added.ID)
	if _, err := q.inputClaimContext(claimContext, added.File, true); err != nil {
		t.Fatal(err)
	}
	added.Allocated = true
	want[added.ID] = added
	assertRows(true)
	clock.Advance(DefaultFileRetention + time.Second)
	released, err := q.ReleaseFileInputClaim(t.Context(), FileInputClaimRelease{Project: added.Project, ClaimID: added.ID, AcceptExpiry: true})
	if err != nil || released.ReleasedAt.IsZero() {
		t.Fatalf("allocated claim release: %+v %v", released, err)
	}
	added.Released, added.SettledAt = true, released.ReleasedAt
	want[added.ID] = added
	assertRows(true)
	before, err := readGet(pinned.root, "state").decode("state")
	if err != nil || !before.(*state).FileInputClaims[old.ID].equal(old) || before.(*state).FileInputClaims[added.ID].ID != "" {
		t.Fatalf("edits changed a pinned publication: %v", err)
	}
	if err := q.Close(); err != nil {
		t.Fatal(err)
	}
	q, err = open(true)
	if err != nil {
		t.Fatal(err)
	}
	assertRows(true)
}
