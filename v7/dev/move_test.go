//go:build darwin || linux

package dev

import (
	"database/sql"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"mycelium/v7/api"
	"mycelium/v7/contract"
	"mycelium/v7/core"
	"mycelium/v7/internal/paged"
	"mycelium/v7/store"
)

// The move stops at every step in turn, as a crash would, and the next run
// continues it. No queue starts until it is finished.
func TestMoveQueueResumesAtEveryStep(t *testing.T) {
	ctx := t.Context()
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	root, _ := returnedMember(t, "move-fixture", func(*store.PagedStandalone) {})
	db, member := filepath.Join(root, "queue.db"), filepath.Join(root, "member")
	owner, record, err := readBackupOwner(member)
	must(err)
	must(os.WriteFile(filepath.Join(root, ".myce-format"), []byte(contract.StateFormat), 0o644))
	// What the first conversion left behind.
	must(os.WriteFile(db, []byte("sealed"), 0o600))
	must(os.WriteFile(db+"-wal", []byte("its log"), 0o600))
	open := func() (*QueueNode, error) {
		return NewQueue(QueueConfig{DB: db, Clock: contract.SystemClock{}, API: api.Options{Token: "test"}})
	}

	n, err := open()
	must(err)
	must(n.Queue.SetSetting(ctx, "core.attempt-custody-v1", []byte("true")))
	inv := contract.Inventory{Kind: contract.MachineKind{OS: "linux", Arch: "amd64", Platforms: []string{"cpu"}}, LogicalCPUs: 4, RAMBytes: 8 << 30, Fingerprint: "f"}
	round := contract.Checkin{Machine: "worker", Session: "s", Ledger: "l", LedgerComplete: true, TerminalGeneration: "move-fixture", Version: "v2",
		Round: 1, Inventory: &inv, Sample: contract.Sample{At: time.Now(), FreeCPUs: 4, Pools: []contract.Pool{{Name: "ram", CapacityBytes: inv.RAMBytes, FreeBytes: inv.RAMBytes}}}}
	_, err = n.Queue.Checkin(ctx, round)
	must(err)
	job, err := n.Queue.Submit(ctx, contract.SubmitRequest{Spec: contract.Spec{Name: "t", Project: "p", Run: contract.RunSpec{Command: []string{"true"}}}})
	must(err)
	must(n.Close())

	if err := MoveQueue(ctx, db, "v3", true, io.Discard); err == nil || !strings.Contains(err.Error(), "machine worker last ran v2") {
		t.Fatalf("a worker on another release: %v", err)
	}
	must(MoveQueue(ctx, db, "v2", false, io.Discard))
	n, err = open()
	must(err) // nothing has changed yet
	must(n.Close())

	crash := errors.New("crash")
	runbook, err := os.ReadFile("../../docs/operations.md")
	must(err)
	sealed := t.TempDir()
	follow := func(section, sealed string) error {
		t.Helper()
		_, steps, _ := strings.Cut(string(runbook), "```sh "+section+"\n")
		steps, _, ok := strings.Cut(steps, "```")
		if !ok {
			t.Fatalf("the runbook has no steps to %s", section)
		}
		cmd := exec.Command("sh", "-c", steps)
		cmd.Dir, cmd.Env = root, append(os.Environ(), "SEALED="+sealed)
		if out, err := cmd.CombinedOutput(); err != nil {
			return fmt.Errorf("%s: %w: %s", section, err, out)
		}
		return nil
	}
	must(follow("seal", sealed))
	next := filepath.Join(root, moveNext)
	for _, step := range []string{"ended", "signed", "recorded", "cleared", "placed"} {
		err := moveQueue(ctx, db, "v2", true, io.Discard, func(at string) error {
			if at == step {
				return crash
			}
			return nil
		})
		if !errors.Is(err, crash) {
			t.Fatalf("did not reach %s: %v", step, err)
		}
		if n, err := open(); err == nil || !strings.Contains(err.Error(), "myce queue move --apply") {
			t.Fatalf("after %s a queue started: %v %v", step, n, err)
		}
		if _, err := paged.OpenWriter(filepath.Join(member, "projection"), owner.Limits, record.Root); !errors.Is(err, paged.ErrBase) {
			t.Fatalf("after %s an older release can open the old queue: %v", step, err)
		}
		if step != "signed" {
			continue
		}
		// While another process reads it, SQLite can't fold the move in.
		reader, err := sql.Open("sqlite", "file:"+next+"?mode=ro")
		must(err)
		tx, err := reader.Begin()
		must(err)
		var rows int
		must(tx.QueryRow("SELECT count(*) FROM settings").Scan(&rows))
		if err := MoveQueue(ctx, db, "v2", true, io.Discard); err == nil || !strings.Contains(err.Error(), "another process has") {
			t.Fatalf("moved a database another process reads: %v", err)
		}
		must(errors.Join(tx.Rollback(), reader.Close()))
	}
	must(MoveQueue(ctx, db, "v2", true, io.Discard))
	must(MoveQueue(ctx, db, "v2", true, io.Discard)) // already moved

	// The old queue can't come back beside the new one.
	must(os.Mkdir(member, 0o700))
	for _, name := range []string{"member.json", "retired.json"} {
		raw, err := os.ReadFile(filepath.Join(root, moveEnded, name))
		must(err)
		must(os.WriteFile(filepath.Join(member, name), raw, 0o600))
	}
	backup := filepath.Join(t.TempDir(), "queue-backup.bin")
	must(os.WriteFile(backup, []byte("an old image"), 0o600))
	if err := RestoreQueueBackup(ctx, backup, member, io.Discard); err == nil || !strings.Contains(err.Error(), "moved to a plain database") {
		t.Fatalf("restored the old queue: %v", err)
	}
	if n, err := open(); err == nil || !strings.Contains(err.Error(), "moved to a plain database") {
		t.Fatalf("served the old queue: %v %v", n, err)
	}
	must(os.RemoveAll(member))

	// Until the new queue has served, the runbook returns to the old one.
	accepted := func() string {
		raw, err := sql.Open("sqlite", "file:"+db+"?mode=ro")
		must(err)
		defer raw.Close()
		var tables string
		must(raw.QueryRow("SELECT group_concat(DISTINCT tbl) FROM changes").Scan(&tables))
		return tables
	}
	n, err = open()
	must(err)
	must(n.Close())
	if got := accepted(); got != "settings" {
		t.Fatalf("a queue nobody used changed %s", got)
	}
	if err := follow("return", filepath.Join(sealed, "none")); err == nil {
		t.Fatal("returned without a sealed copy")
	}
	if n, err := open(); err == nil {
		t.Fatalf("a queue started halfway through the return: %v", n)
	}
	must(follow("return", sealed))
	must(follow("return", sealed)) // interrupted at its very end
	n, err = open()
	must(err)
	if _, plain := n.Queue.(*core.Queue); plain {
		t.Fatal("the new queue still serves")
	}
	if j, err := n.Queue.Job(ctx, job.ID); err != nil || j.State != contract.StateQueued {
		t.Fatalf("the job after the return: %+v %v", j, err)
	}
	must(n.Close())
	left := filepath.Join(member, "moved.json")
	must(os.WriteFile(left, []byte("{}"), 0o600))
	if err := MoveQueue(ctx, db, "v2", true, io.Discard); err == nil || !strings.Contains(err.Error(), "left from an earlier move") {
		t.Fatalf("moved with an earlier move's signature in place: %v", err)
	}
	n, err = open()
	must(err) // the old queue has not ended
	must(n.Close())
	must(os.Remove(left))
	must(follow("seal", sealed))
	must(MoveQueue(ctx, db, "v2", true, io.Discard))

	n, err = open()
	must(err)
	defer n.Close()
	if j, err := n.Queue.Job(ctx, job.ID); err != nil || j.State != contract.StateQueued {
		t.Fatalf("the job after the move: %+v %v", j, err)
	}
	round.Round++
	reply, err := n.Queue.Checkin(ctx, round)
	must(err)
	id := contract.QueueID(n.Queue.(*core.Queue).ID())
	if m := reply.Moved; m == nil || m.Queue != id || !m.Valid(owner.SealKey, owner.Identity.Cluster, record.Root.Term) {
		t.Fatalf("the worker was told %+v by queue %s", m, id)
	}
	if left, _ := filepath.Glob(filepath.Join(root, moveNext+"*")); len(left) != 0 {
		t.Fatalf("left behind: %v", left)
	}
	_, err = n.Queue.Submit(ctx, contract.SubmitRequest{Spec: contract.Spec{Name: "u", Project: "p", Run: contract.RunSpec{Command: []string{"true"}}}})
	must(err)
	if got := accepted(); !strings.Contains(got, "jobs") {
		t.Fatalf("a submitted job changed only %s", got)
	}
}
