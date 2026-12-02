package myce

import (
	"errors"
	"testing"
	"time"
)

// A previous-release member that issued a scoped credential commits the
// format row; this release keeps honouring that fence during the rolling
// upgrade even though it issues none itself.
func TestSharedQueueCredentialFormatFenceFromPreviousRelease(t *testing.T) {
	pg := startProofPostgres(t)
	a := pg.authority(t)
	q, turn := proofOpenSharedQueue(t, a, t.TempDir(), "credential-format", RealClock{})
	ctx := t.Context()
	q.mu.Lock()
	var batch queueWriteBatch
	batch.add("INSERT INTO scoped_credential_format(id) VALUES(1) ON CONFLICT DO NOTHING")
	err := q.commitRows(ctx, &batch, false)
	q.mu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	current, err := a.current(ctx)
	if err != nil || current.credentialFormatAt <= 0 {
		t.Fatalf("credential format was not committed: %v", err)
	}
	if snapshot, err := a.writeSnapshot(ctx, q.db); err != nil || snapshot.sequence != current.head {
		t.Fatalf("could not snapshot: %v", err)
	}
	// An older member cannot take a turn without the transaction format.
	if _, err := a.db.ExecContext(ctx, "UPDATE myce_coordinator_v1 SET handover=handover+1,ready=false WHERE id=1"); err == nil {
		t.Fatal("legacy coordinator update crossed the credential format fence")
	}
	if err := a.renew(ctx, turn, time.Minute, true); err != nil {
		t.Fatal("supporting coordinator could not renew:", err)
	}
	copy, _ := proofCopy(t, a)
	copy.sequence = current.head
	if err := copy.pull(ctx, current); !errors.Is(err, errScopedCredentialFormat) {
		t.Fatalf("promotion replay accepted a copy at head without the format: %v", err)
	}
	copy.sequence = 0
	sequence, err := a.rebuild(ctx, copy.replica, copy.timeout)
	if err != nil || sequence != current.head {
		t.Fatalf("could not rebuild stale copy: %v", err)
	}
	if err := requireScopedCredentialFormat(ctx, copy.replica); err != nil {
		t.Fatal("snapshot omitted the durable format marker:", err)
	}
}
