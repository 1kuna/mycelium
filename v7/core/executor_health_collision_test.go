package core

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"testing"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/internal/command"
	"mycelium/v7/internal/paged"
)

func TestCommandHealthWithRetentionWitnesses(t *testing.T) {
	t.Parallel()
	env := newEnv(t)
	e, _, _ := migrateCommands(t, env)
	ctx := t.Context()
	m := readMember(t, env, e)
	current := []contract.Alert{{Code: "machine_silent", Machine: "example", Since: t0}}
	alerts := func(contract.View) []contract.Alert { return current }
	e.alerts = alerts
	var pending contract.HealthDelivery
	send := func(_ context.Context, row contract.HealthDelivery) error {
		pending = row
		return errors.New("fixture receiver unavailable")
	}
	due, err := m.DeliverHealth(ctx, send)
	must(t, err)
	if pending.ID == "" || !due.Equal(t0.Add(5*time.Second)) {
		t.Fatalf("opening retry: %+v due %s", pending, due)
	}

	// Keep the original proof header, real witness keys and pending health
	// record together in the same maintenance owner, as in an old image.
	const witnesses = 3800
	editRetentionFixture(t, e, func(b *paged.Batch) error {
		for i := range witnesses {
			row := retentionWitness{ID: fmt.Sprintf("converted-%d", i), Row: int64(i + 1)}
			if err := putJSON(b, historyEvidenceKey(row.ID), row); err != nil {
				return err
			}
		}
		return putJSON(b, maintenanceKey(retentionEvidence, 0), retentionImport{Complete: true})
	})
	must(t, e.data.PrepareIndex(ctx))
	jobCommandAt(t, e, command.Request{Op: command.SetSetting, First: "indexed"}, true, workerChoices(e, 2))
	must(t, e.ensureRetention(ctx))
	warm := func(v *paged.View) error { return e.eachHealth(v, func(healthRow) error { return nil }) }
	must(t, e.data.Read(ctx, warm))

	// An unrelated witness edit changes the owning range digest. The
	// writer should revisit only the affected paths and the pending row.
	base := e.data.Current()
	next := base.Position
	next.Index++
	next.Sequence++
	binding := paged.Binding{Base: base, Next: next, Command: sha256.Sum256([]byte("remove witness"))}
	seal, done, err := e.data.AdvanceIndexed(ctx, binding, 0, func(b *paged.Batch, _ *paged.Cursor) (bool, error) {
		return true, b.Delete(historyEvidenceKey("converted-1"))
	})
	must(t, err)
	if !done {
		t.Fatal("witness deletion did not seal")
	}
	must(t, e.data.Publish(ctx, binding, seal))
	meter := paged.ReadMeter{Space: paged.Maintenance}
	start := time.Now()
	must(t, e.data.ReadDecision(meter.Context(ctx), warm))
	t.Logf("warm selection after witness expiry: %s, %d maintenance records", time.Since(start), meter.SpaceRecords.Load())
	if n := meter.SpaceRecords.Load(); n == 0 || n > 256 {
		t.Fatalf("warm selection read %d maintenance records for %d witnesses", n, witnesses)
	}
	none := func(context.Context, contract.HealthDelivery) error {
		t.Fatal("hook attempted before its durable due time")
		return nil
	}
	gotDue, err := m.DeliverHealth(ctx, none)
	must(t, err)
	if !gotDue.Equal(due) {
		t.Fatalf("due changed across witness publication: %s vs %s", gotDue, due)
	}

	// Replay the same ordered pass cold from the mixed root. An index is
	// disposable and cannot change any logical effect or the sealed root.
	fork := forkProjection(t, e)
	fork.alerts = alerts
	in, err := (command.Event{Op: command.HealthPass}).Input()
	must(t, err)
	choices := workerChoices(e, 2)
	x, _, err := e.begin(ctx, in, bytes.NewReader(nil), choices, false)
	must(t, err)
	_, done, err = x.step(ctx)
	must(t, err)
	if done {
		t.Fatal("fixture did not leave a private decision to resume")
	}
	dir := e.scratch
	must(t, e.data.Close())
	e = testExecutor(t, dir)
	e.alerts = alerts
	m = readMember(t, env, e)
	x, _, err = e.begin(ctx, in, bytes.NewReader(nil), choices, false)
	must(t, err)
	facts := finishCommand(t, x)
	replay, _, err := fork.begin(ctx, in, bytes.NewReader(nil), facts, true)
	must(t, err)
	if got := finishCommand(t, replay); got != facts {
		t.Fatalf("cold replay changed effects: %+v", got)
	}
	must(t, x.publish(ctx, in, facts))

	success := func(_ context.Context, got contract.HealthDelivery) error {
		if got.ID != pending.ID {
			t.Fatalf("delivery ID changed: %+v", got)
		}
		pending = got
		return nil
	}
	env.clock.Advance(5 * time.Second)
	_, err = m.DeliverHealth(ctx, success)
	must(t, err)
	if pending.Opened || pending.Closing || pending.Failures != 1 {
		t.Fatalf("wrong opening retry: %+v", pending)
	}
	current = nil
	pending = contract.HealthDelivery{}
	due, err = m.DeliverHealth(ctx, send)
	must(t, err)
	if !pending.Opened || !pending.Closing || pending.ID == "" {
		t.Fatalf("closing obligation was lost: %+v", pending)
	}

	var image bytes.Buffer
	must(t, e.data.WriteBackup(ctx, func(_ context.Context, _ paged.Root, write func(io.Writer) error) error {
		return write(&image)
	}))
	dir = t.TempDir()
	restored := testExecutor(t, dir)
	must(t, restored.data.InstallCommitted(ctx, &image, e.data.Current()))
	must(t, restored.data.PrepareIndex(ctx))
	must(t, restored.data.Close())
	restored = testExecutor(t, dir)
	restored.alerts = alerts
	m = readMember(t, env, restored)
	gotDue, err = m.DeliverHealth(ctx, none)
	must(t, err)
	if !gotDue.Equal(due) {
		t.Fatalf("closing due time after restore = %s, want %s", gotDue, due)
	}
	env.clock.Advance(5 * time.Second)
	gotDue, err = m.DeliverHealth(ctx, success)
	must(t, err)
	if !gotDue.IsZero() || !pending.Closing || pending.Failures != 1 {
		t.Fatalf("closing retry after restore: %+v due %s", pending, gotDue)
	}
	must(t, restored.data.Read(ctx, func(v *paged.View) error {
		if err := restored.eachHealth(v, func(row healthRow) error {
			t.Fatalf("successful close kept health row: %+v", row)
			return nil
		}); err != nil {
			return err
		}
		key := historyEvidenceKey("converted-0")
		var witness retentionWitness
		if err := readJSON(v, key, &witness); err != nil {
			return err
		}
		if !witness.validAt(key) || witness.Row != 1 {
			t.Fatalf("backup or health delivery changed witness: %+v", witness)
		}
		return v.Verify()
	}))
}

func TestHealthRejectsMismatchedPersistedKey(t *testing.T) {
	t.Parallel()
	env := newEnv(t)
	e, _, _ := migrateCommands(t, env)
	editRetentionFixture(t, e, func(b *paged.Batch) error {
		return putJSON(b, healthKey("mismatched"), healthRow{
			Key: "original", Revision: 1, HealthDelivery: contract.HealthDelivery{ID: "health/original"},
		})
	})
	in, err := (command.Event{Op: command.HealthPass}).Input()
	must(t, err)
	if _, _, err := e.begin(t.Context(), in, bytes.NewReader(nil), testChoices(e), false); !errors.Is(err, paged.ErrCorrupt) {
		t.Fatalf("mismatched health key returned %v", err)
	}
}
