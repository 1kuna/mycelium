package core

import (
	"context"
	"crypto/rand"
	"errors"

	"mycelium/v7/contract"
	"mycelium/v7/shared"
	"mycelium/v7/store"
)

const fileCallbackID = "file-callback"

// OnStored, OnReused and OnCapacityRefused can arrive without an operation
// ID. Each such invocation is a new observation (even for the same digest).
// Give it a private one-call session. Only the owner can create these, and
// there is no caller retry identity to retain after the next callback.
// Explicit IDs use ordinary receipts and survive across terms.
func fileOperation[T any](ctx context.Context, method string, request T) (store.Operation, error) {
	op, _, err := ownRequest(ctx, method, request)
	if err == nil && op.ID == "" {
		op.ID, op.Session, op.Round = fileCallbackID, rand.Text(), 1
	}
	return op, err
}

// FileStored indexes an upload without clearing an outstanding condemnation.
func (l *Leader) FileStored(ctx context.Context, ref contract.FileRef) error {
	op, err := fileOperation(ctx, "file-stored", ref)
	if err != nil {
		return err
	}
	_, err = l.write(ctx, shared.Control, op, func(d decision) ([]byte, error) {
		return nil, d.seeFile(ref)
	})
	return err
}

var errFileAbsent = errors.New("file is absent")

// FileReused checks the receipt before touching storage. Neither the
// queue lock nor the Raft owner spans Stat. Recheck the exact digest's
// fence on the owner before renewing its retention.
func (l *Leader) FileReused(ctx context.Context, ref contract.FileRef) (bool, error) {
	op, err := fileOperation(ctx, "file-reused", ref)
	if err != nil {
		return false, err
	}
	var epoch uint64
	_, err = l.write(ctx, shared.Control, op, func(d decision) ([]byte, error) {
		epoch = d.epoch
		return nil, errNeedsPreparation
	})
	if err != errNeedsPreparation {
		return err == nil, err
	}
	var found bool
	var statErr error
	if blobs := l.q.cfg.Blobs; blobs != nil {
		found, statErr = blobs.Stat(ctx, ref)
	}
	_, err = l.write(ctx, shared.Control, op, func(d decision) ([]byte, error) {
		if statErr != nil {
			return nil, statErr
		}
		if !found {
			return nil, errFileAbsent
		}
		if err := d.fenced("file", epoch, contract.FileManifest{"file": ref}); err != nil {
			return nil, err
		}
		return nil, d.seeFile(ref)
	})
	if err == errFileAbsent {
		return false, nil
	}
	return err == nil, err
}

func (l *Leader) RecordStoreRefusal(machine, stage, remedy string, bytes uint64) error {
	ctx := context.Background()
	miss := contract.CapacityMiss{Machine: machine, Cause: contract.CapacityDisk, Refusal: stage, Remedy: remedy, Bytes: bytes}
	op, err := fileOperation(ctx, "store-refusal", miss)
	if err != nil {
		return err
	}
	_, err = l.write(ctx, shared.Background, op, func(d decision) ([]byte, error) {
		return nil, d.change(func(w *txn) error {
			miss.At = w.now
			w.recordCapacity(miss)
			return nil
		})
	})
	return err
}
