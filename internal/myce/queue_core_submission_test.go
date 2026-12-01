//go:build queuecore

package myce

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"mycelium/internal/jobfiles"
)

func TestQueueCoreSubmitVerifiesInputsAndReusesReceipt(t *testing.T) {
	writer, clock, store := openCoreTestWriter(t, nil)
	ctx := t.Context()
	dir := t.TempDir()
	blobs, err := jobfiles.OpenStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	config := coreSubmitConfig{clock: clock, checkpointRoot: t.TempDir(), files: newCoreFiles(blobs, false)}
	req := spec("experiment")
	req.SubmissionKey = "keyed-input"
	data := []byte("input")
	ref := FileRef{SHA256: fmt.Sprintf("%x", sha256.Sum256(data)), SizeBytes: int64(len(data))}
	req.Files = FileManifest{"input": ref}
	submit := func() (*Job, error) { return submitCore(ctx, writer, store, config, req) }
	checkCode := func(err error, code string) {
		t.Helper()
		var reply *HTTPError
		if !errors.As(err, &reply) || reply.Code != code {
			t.Fatalf("got %v, want %s", err, code)
		}
	}
	if _, err := submit(); err != nil {
		checkCode(err, "input_blob_missing")
	} else {
		t.Fatal("missing input accepted")
	}
	if err := os.WriteFile(filepath.Join(dir, "blobs", ref.SHA256), []byte("bogus"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := submit(); err != nil {
		checkCode(err, "input_blob_corrupt")
	} else {
		t.Fatal("wrong input content accepted")
	}
	if err := os.Remove(filepath.Join(dir, "blobs", ref.SHA256)); err != nil {
		t.Fatal(err)
	}
	if err := blobs.Put(ctx, ref, bytes.NewReader(data)); err != nil {
		t.Fatal(err)
	}
	claim := &FileInputClaim{ID: "claim", Project: req.Project, File: ref, At: clock.Now()}
	if err := writer.Write(ctx, func(tx *coreTx) error {
		tx.Set(coreInputClaimKey(claim.ID), &coreRecord{catalog: claim})
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	job, err := submit()
	if err != nil || job == nil || job.SubmissionReused {
		t.Fatalf("verified submit = %v, %v", job, err)
	}
	if err := writer.Write(ctx, func(tx *coreTx) error {
		settled, err := coreInputClaim(tx, claim.ID)
		if err == nil && (settled == nil || !settled.SettledAt.Equal(job.Queued)) {
			t.Errorf("input claim was not settled in job commit: %+v", settled)
		}
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(filepath.Join(dir, "blobs", ref.SHA256)); err != nil {
		t.Fatal(err)
	}
	if replay, err := submit(); err != nil || replay == nil || !replay.SubmissionReused || replay.ID != job.ID {
		t.Fatalf("receipt replay after input removal = %v, %v", replay, err)
	}
	if cancel, err := cancelCoreSubmission(ctx, writer, req.Project, req.SubmissionKey); err != nil ||
		cancel.JobID == nil || *cancel.JobID != job.ID || cancel.State != "cancelled" {
		t.Fatalf("cancel existing receipt = %+v, %v", cancel, err)
	}
	req.SubmissionKey = "cancel-before-submit"
	if cancel, err := cancelCoreSubmission(ctx, writer, req.Project, req.SubmissionKey); err != nil || cancel.State != "absent" {
		t.Fatalf("cancel absent submission = %+v, %v", cancel, err)
	}
	if cancelled, err := submit(); err != nil || cancelled == nil || cancelled.State != "cancelled" {
		t.Fatalf("reserved cancellation lost to missing input = %v, %v", cancelled, err)
	}
}
