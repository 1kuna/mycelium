package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"mycelium/internal/authoring"
	"mycelium/internal/myce"
)

func TestObserverRetiresOneArmWhilePeerDelivers(t *testing.T) {
	root := t.TempDir()
	var peerDone atomic.Bool
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		state := "running"
		if peerDone.Load() {
			state = "succeeded"
		}
		switch r.URL.Path {
		case "/api/wait":
			var request myce.WaitRequest
			if err := json.NewDecoder(r.Body).Decode(&request); err != nil || !reflect.DeepEqual(request.IDs, []string{"peer"}) {
				t.Errorf("observer should read only the peer: %v %v", request.IDs, err)
			}
			fmt.Fprintf(w, `{"jobs":[{"id":"peer","state":%q,"revision":1}]}`, state)
		case "/api/jobs/peer":
			fmt.Fprintf(w, `{"id":"peer","state":%q}`, state)
		default:
			t.Errorf("unexpected observer request: %s", r.URL.Path)
			http.NotFound(w, r)
		}
	}))
	defer server.Close()
	events := filepath.Join(root, "events")
	hook := filepath.Join(root, "private-notifier")
	if err := os.WriteFile(hook, []byte("#!/bin/sh\ncat >> "+shellArg(events)+"\nprintf '\\n' >> "+shellArg(events)+"\n"), 0700); err != nil {
		t.Fatal(err)
	}
	target := profileReceipt{JobID: "target", Nonce: "target-receipt", ArmNonce: "target-arm", Status: "succeeded",
		Observation: "not_armed", DeliveryStatus: "pending",
		PendingNotification: &profileNotification{JobID: "target", DeliveryID: "target-delivery", Status: "succeeded"}}
	addArm := func(receipt profileReceipt) (dir, entry string) {
		dir = filepath.Join(root, receipt.JobID)
		if err := os.Mkdir(dir, 0700); err != nil {
			t.Fatal(err)
		}
		if err := saveProfileJSON(filepath.Join(dir, "receipt.json"), receipt); err != nil {
			t.Fatal(err)
		}
		entry = filepath.Join(root, authoring.Digest(dir)+".json")
		reg := sharedProfileRegistration{Directory: dir, Observer: profileObserver{Queue: server.URL, Notify: hook},
			Token: "private-authority", NotifyEnv: []string{"PATH=private-wake-environment"}}
		// The peer uses the real local hook, including the normal PATH for cat.
		if receipt.JobID == "peer" {
			reg.NotifyEnv = nil
		}
		if err := saveProfileJSON(entry, reg); err != nil {
			t.Fatal(err)
		}
		return dir, entry
	}
	dir, entry := addArm(target)
	peerDir, peerEntry := addArm(profileReceipt{JobID: "peer", Nonce: "peer-receipt", ArmNonce: "peer-arm", Status: "running", Observation: "armed"})
	targetLock, err := profileLock(filepath.Join(dir, "watch.lock"))
	if err != nil {
		t.Fatal(err)
	}
	defer targetLock.Close()
	owner, err := profileLock(filepath.Join(root, "observer.lock"))
	if err != nil {
		t.Fatal(err)
	}
	defer owner.Close()

	inventory := func() map[string]observerArmDiagnostic {
		t.Helper()
		var out bytes.Buffer
		if err := waitCommand(t.Context(), []string{"--observer-arms", "--observer-dir", root}, &out, &out); err != nil {
			t.Fatal(err)
		}
		for _, secret := range []string{root, server.URL, hook, "private-authority", "private-wake-environment", target.Nonce} {
			if strings.Contains(out.String(), secret) {
				t.Fatal("inventory leaked private registration or receipt data")
			}
		}
		var result struct {
			Arms       []observerArmDiagnostic
			Unreadable int
		}
		if err := json.NewDecoder(&out).Decode(&result); err != nil || result.Unreadable != 0 || len(result.Arms) != 2 {
			t.Fatalf("inventory: %+v, %v", result, err)
		}
		byJob := make(map[string]observerArmDiagnostic)
		for _, arm := range result.Arms {
			byJob[arm.JobID] = arm
		}
		return byJob
	}
	retire := func(id string) error {
		var out bytes.Buffer
		return waitCommand(t.Context(), []string{"--observer-retire", id, "--observer-dir", root}, &out, &out)
	}
	refused := func(id, reason string) {
		t.Helper()
		if err := retire(id); exitCode(err) != 2 || !strings.Contains(err.Error(), reason) {
			t.Fatalf("wanted refusal %q, got %v", reason, err)
		}
		if _, err := os.Stat(entry); err != nil {
			t.Fatal("refusal lost target registration:", err)
		}
	}
	targetPath := filepath.Join(dir, "receipt.json")
	saveTarget := func() {
		t.Helper()
		lock, err := profileLock(filepath.Join(dir, "watch.lock"))
		if err != nil {
			t.Fatal(err)
		}
		defer lock.Close()
		if err := saveProfileJSON(targetPath, target); err != nil {
			t.Fatal(err)
		}
	}
	clock := &waitClock{now: time.Now()}
	err = runSharedProfileLoop(t.Context(), root, owner, clock, func(_ context.Context, delay time.Duration) error {
		clock.advance(delay)
		if peerDone.Load() {
			return errors.New("peer did not retire after terminal delivery")
		}
		arms := inventory()
		pending := arms["target"]
		if pending.JobID != "target" || pending.ReceiptState != "succeeded" || !pending.PendingDelivery || pending.DeliveryID != "target-delivery" {
			t.Fatalf("incorrect pending arm identity: %+v", pending)
		}
		refused(arms["peer"].SnapshotID, "active watch owner")
		if err := targetLock.Close(); err != nil {
			t.Fatal(err)
		}
		refused(pending.SnapshotID, "delivery is pending or ambiguous")
		var saved profileReceipt
		if err := readProfileJSON(targetPath, &saved); err != nil || !reflect.DeepEqual(saved.PendingNotification, target.PendingNotification) {
			t.Fatalf("pending delivery changed: %v", err)
		}

		target.Status, target.DeliveryStatus, target.PendingNotification = "running", "", nil
		saveTarget()
		refused(inventory()["target"].SnapshotID, "does not prove a terminal job")
		target.Status, target.DeliveryStatus = "succeeded", "failed"
		saveTarget()
		refused(inventory()["target"].SnapshotID, "does not prove settled delivery")
		target.DeliveryID = "target-delivery"
		saveTarget()
		stale := inventory()["target"].SnapshotID
		target.DeliveryID = "target-new-delivery"
		saveTarget()
		refused(stale, "snapshot no longer matches")
		stale = inventory()["target"].SnapshotID
		target.ArmNonce = "target-rearmed"
		saveTarget()
		if _, err := retireObserverArmLocked(entry, dir, stale); exitCode(err) != 2 || !strings.Contains(err.Error(), "snapshot no longer matches") {
			t.Fatalf("retirement accepted a stale arm after taking its lock: %v", err)
		}
		if err := retire(inventory()["target"].SnapshotID); err != nil {
			t.Fatal(err)
		}
		if _, err := os.Stat(entry); !os.IsNotExist(err) {
			t.Fatal("target registration remains:", err)
		}
		if err := readProfileJSON(targetPath, &saved); err != nil || !reflect.DeepEqual(saved, target) {
			t.Fatal("retirement changed the durable receipt:", err)
		}
		if _, err := os.Stat(peerEntry); err != nil {
			t.Fatal("retirement lost peer registration:", err)
		}
		targetFree, err := profileLock(filepath.Join(dir, "watch.lock"))
		if err != nil {
			t.Fatal("retired arm still has an owner:", err)
		}
		targetFree.Close()
		if peerLock, err := profileLock(filepath.Join(peerDir, "watch.lock")); err == nil {
			peerLock.Close()
			t.Fatal("peer lost active ownership")
		} else if !errors.Is(err, syscall.EWOULDBLOCK) && !errors.Is(err, syscall.EAGAIN) {
			t.Fatal("peer lost active ownership:", err)
		}
		peerDone.Store(true)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(events)
	var delivery profileNotification
	if err != nil || json.Unmarshal(data, &delivery) != nil || delivery.JobID != "peer" || delivery.DeliveryID == "" {
		t.Fatalf("expected exactly one peer delivery, got %q (%v)", data, err)
	}
	var peer profileReceipt
	if err := readProfileJSON(filepath.Join(peerDir, "receipt.json"), &peer); err != nil || peer.DeliveryStatus != "delivered" || peer.DeliveryID != delivery.DeliveryID {
		t.Fatalf("peer delivery acknowledgement differs from emitted delivery: %v", err)
	}
}

func TestObserverDiagnosticsAtomicWithoutSync(t *testing.T) {
	original := profileJSONSync
	t.Cleanup(func() { profileJSONSync = original })
	var syncedDirectories []bool
	profileJSONSync = func(f *os.File) error {
		info, err := f.Stat()
		if err != nil {
			return err
		}
		syncedDirectories = append(syncedDirectories, info.IsDir())
		return original(f)
	}
	root := t.TempDir()
	diagnostics := newObserverDiagnostics(root, &waitClock{now: time.Now()})
	if err := diagnostics.record("started", "", nil, true); err != nil {
		t.Fatal(err)
	}
	read := diagnostics.beginRead(1)
	read.phase("batch_read", "fixture-job", nil)
	var status observerDiagnostic
	path := filepath.Join(root, "observer.status")
	if err := readProfileJSON(path, &status); err != nil || status.Readers[read.id].Phase != "batch_read" {
		t.Fatalf("missing complete diagnostic snapshot: %+v %v", status, err)
	}
	read.done()
	if err := diagnostics.record("waiting", "", nil, false); err != nil {
		t.Fatal(err)
	}
	if err := readProfileJSON(path, &status); err != nil || status.Phase != "waiting" || len(status.Readers) != 0 {
		t.Fatalf("missing replacement diagnostic snapshot: %+v %v", status, err)
	}
	if len(syncedDirectories) != 0 {
		t.Fatalf("reconstructible diagnostics performed durable syncs: %v", syncedDirectories)
	}
	// The same storage layer must still sync both receipt bytes and the renamed
	// directory entry before acknowledging an arm or completed delivery.
	if err := saveProfileJSON(filepath.Join(root, "receipt.json"), profileReceipt{Observation: "armed"}); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(syncedDirectories, []bool{false, true}) {
		t.Fatalf("receipt lost file/directory durability: %v", syncedDirectories)
	}
}
