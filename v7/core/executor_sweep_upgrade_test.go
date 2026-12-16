package core

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/files"
	"mycelium/v7/internal/command"
	"mycelium/v7/internal/paged"
	"mycelium/v7/shared"
	"mycelium/v7/store"
)

func TestMemberUpgradesUnfinishedFileSweep(t *testing.T) {
	t.Parallel()
	env := newEnv(t)
	ctx := t.Context()
	bytes := "replacement contents"
	replacement := contract.FileRef{SHA256: fmt.Sprintf("%x", sha256.Sum256([]byte(bytes))), SizeBytes: int64(len(bytes))}
	lostBytes := "replacement unlinked by the old sweep"
	lost := contract.FileRef{SHA256: fmt.Sprintf("%x", sha256.Sum256([]byte(lostBytes))), SizeBytes: int64(len(lostBytes))}
	coldBytes := "second replacement survived on cold storage"
	coldRef := contract.FileRef{SHA256: fmt.Sprintf("%x", sha256.Sum256([]byte(coldBytes))), SizeBytes: int64(len(coldBytes))}
	checkpointBytes := "checkpoint of the job reopened during the old sweep"
	checkpoint := contract.FileRef{SHA256: fmt.Sprintf("%x", sha256.Sum256([]byte(checkpointBytes))), SizeBytes: int64(len(checkpointBytes))}
	missingCheckpoint := ref(1)
	refs := []contract.FileRef{missingCheckpoint, checkpoint, ref(3), replacement, lost, coldRef}
	for _, file := range refs {
		must(t, env.q.FileStored(ctx, file))
	}
	// This is the old resume result: a queued, reopened job with the
	// same checkpoint generation the old sweep selected while it was failed.
	_, err := env.q.db.Write(func(tx *store.Tx) error {
		if err := tx.PutJob(&store.Job{ID: "reopened", Spec: spec("checkpoint"), State: contract.StateQueued,
			Queued: t0, WaitingSince: t0, PauseRevision: 1, Revision: 2,
			Checkpoint: &store.Checkpoint{Generation: 1, Marker: checkpoint}}); err != nil {
			return err
		}
		return tx.PutJob(&store.Job{ID: "recoverable", Spec: spec("checkpoint"), State: contract.StateFailed,
			Queued: t0, FinishedAt: tptr(t0), Revision: 1, Diagnostic: "infrastructure_retries_exhausted",
			Checkpoint: &store.Checkpoint{Generation: 1, Marker: missingCheckpoint}})
	})
	must(t, err)
	e, _, _ := migrateCommands(t, env)
	must(t, e.data.PrepareIndex(ctx))
	base := e.data.Current()
	next := base.Position
	next.Index++
	next.Sequence++
	must(t, e.data.Update(ctx, base, next, func(b *paged.Batch) error {
		header := struct {
			Revision, Total, Recorded, Pending uint64
			Cutoff                             int64
		}{next.Sequence, uint64(len(refs)), 1, 1, t0.UnixNano()}
		if err := putJSON(b, maintenanceKey(legacySweepHeader, 0), header); err != nil {
			return err
		}
		if err := putJSON(b, maintenanceKey(legacySweepSuccess, 1), uint64(1)); err != nil {
			return err
		}
		for i, ref := range refs {
			file := store.File{FileRef: ref, Seen: t0}
			if err := putJSON(b, maintenanceKey(sweepItems, uint64(i+1)), sweepItem{File: file}); err != nil {
				return err
			}
			if err := putJSON(b, fileKey(fileCleanup, file.SHA256), file.SHA256); err != nil {
				return err
			}
		}
		return nil
	}))
	root := t.TempDir()
	var m *Member
	blobs, err := files.OpenStore(root, 0, files.OnExpired(func(ctx context.Context, sha string) (bool, error) {
		if m == nil {
			return false, nil
		}
		return m.FileExpired(ctx, sha)
	}))
	must(t, err)
	// An old unlink can install its local marker before the NAS operation
	// or the acknowledgement. The second marker has no acknowledgement. The
	// fourth file has been re-uploaded, leaving an item at ordinal zero.
	must(t, blobs.RemoveGuarded(ctx, missingCheckpoint, func() (bool, error) { return true, nil }))
	must(t, blobs.RemoveGuarded(ctx, checkpoint, func() (bool, error) { return true, nil }))
	must(t, blobs.Put(ctx, strings.NewReader(bytes), replacement))
	jobCommandAt(t, e, command.Request{Op: command.FileStored}, replacement, workerChoices(e, 2))
	must(t, blobs.Put(ctx, strings.NewReader(lostBytes), lost))
	jobCommandAt(t, e, command.Request{Op: command.FileStored}, lost, workerChoices(e, 2))
	must(t, blobs.Put(ctx, strings.NewReader(coldBytes), coldRef))
	jobCommandAt(t, e, command.Request{Op: command.FileStored}, coldRef, workerChoices(e, 2))
	must(t, blobs.RemoveGuarded(ctx, coldRef, func() (bool, error) { return true, nil }))
	// The old unlink had already passed its fence check when the upload
	// committed. Crash after the marker for the first replacement, and
	// after unlinking the bytes for the second.
	marker := filepath.Join(root, "blobs", replacement.SHA256[:2], replacement.SHA256+".expired")
	must(t, os.WriteFile(marker, nil, 0o600))
	must(t, blobs.RemoveGuarded(ctx, lost, func() (bool, error) { return true, nil }))
	if present, err := blobs.Stat(ctx, replacement); err != nil || present {
		t.Fatalf("legacy marker did not hide the replacement: %t, %v", present, err)
	}
	dir := e.scratch
	must(t, e.data.Close())
	e = testExecutor(t, dir)
	m = readMember(t, env, e)
	m.seal = &contract.TerminalSeal{}
	m.config.Blobs = blobs
	cold := filepath.Join(t.TempDir(), "not-mounted")
	blobs.WithColdTier(cold, "", 0, m, env.clock, nil)
	// Startup conversion is one root publication, and another startup is a no-op.
	index := e.data.Current().Index
	must(t, m.UpgradeLegacyFileSweep(ctx))
	must(t, m.UpgradeLegacyFileSweep(ctx))
	if got := e.data.Current().Index; got != index+1 {
		t.Fatalf("startup published %d roots", got-index)
	}
	must(t, e.data.Read(ctx, func(v *paged.View) error {
		for _, key := range []paged.Key{maintenanceKey(legacySweepHeader, 0), maintenanceKey(legacySweepSuccess, 1),
			maintenanceKey(sweepItems, 1), maintenanceKey(sweepItems, 2), maintenanceKey(sweepItems, 3), maintenanceKey(sweepItems, 4), maintenanceKey(sweepItems, 5), maintenanceKey(sweepItems, 6),
			fileKey(fileCleanup, ref(3).SHA256), fileKey(fileCleanup, replacement.SHA256)} {
			if err := readJSON(v, key, new(any)); !errors.Is(err, paged.ErrMissing) {
				return fmt.Errorf("legacy sweep row %+v survived: %v", key, err)
			}
		}
		return nil
	}))
	// The replacement with no hot copy would open the missing NAS if
	// startup attempted reconciliation. Its index must remain intact.
	checkServing := func() {
		t.Helper()
		_, indexed, err := m.IndexedFile(lost.SHA256)
		must(t, err)
		if !indexed {
			t.Fatal("quarantined replacement was removed from the index")
		}
		response := httptest.NewRecorder()
		blobs.Handler().ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/api/files/blobs/"+lost.SHA256, nil))
		if response.Code != http.StatusServiceUnavailable || !strings.Contains(response.Body.String(), contract.CodeFileReconciliationPending) {
			t.Fatalf("quarantined replacement: %d %s", response.Code, response.Body.String())
		}
		must(t, m.SetSetting(ctx, "available", []byte("true")))
	}
	checkServing()
	_, indexed, err := m.IndexedFile(checkpoint.SHA256)
	must(t, err)
	if !indexed {
		t.Fatal("conversion expired the reopened job's checkpoint")
	}
	must(t, m.ReclaimFiles(ctx, func(_ context.Context, target SweepTarget) error {
		return fmt.Errorf("conversion authorized physical deletion of %s", target.Ref.SHA256)
	}))
	missingNAS := stalledLegacyRestore{Store: blobs, done: make(chan legacyProbeResult, 4)}
	m.config.Blobs = missingNAS
	must(t, m.ReconcileLegacyReplacements(ctx))
	for range 4 {
		if err := waitLegacyProbe(t, missingNAS.done).err; !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("missing NAS should leave a visible error: %v", err)
		}
	}
	checkServing()
	got, err := blobs.Open(ctx, replacement)
	must(t, err)
	data, err := io.ReadAll(got)
	must(t, err)
	must(t, got.Close())
	if string(data) != bytes {
		t.Fatalf("hot replacement read %q", data)
	}

	// Restart before repair to exercise the persisted pending record.
	must(t, e.data.Close())
	e = testExecutor(t, dir)
	m = readMember(t, env, e)
	m.seal = &contract.TerminalSeal{}
	blobs.WithColdTier(cold, "", 0, m, env.clock, nil)
	for file, contents := range map[contract.FileRef]string{checkpoint: checkpointBytes, coldRef: coldBytes} {
		coldPath := filepath.Join(cold, "blobs", file.SHA256[:2], file.SHA256)
		must(t, os.MkdirAll(filepath.Dir(coldPath), 0o700))
		must(t, os.WriteFile(coldPath, []byte(contents), 0o600))
	}
	stalled := stalledLegacyRestore{Store: blobs, blocked: lost, entered: make(chan struct{}),
		release: make(chan struct{}), done: make(chan legacyProbeResult, 4)}
	m.config.Blobs = stalled
	// The configured replacement probe is blocked from the moment this
	// startup begins. Only the later maintenance pass should enter it.
	startupCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	must(t, m.UpgradeLegacyFileSweep(startupCtx))
	select {
	case <-stalled.entered:
		t.Fatal("startup entered the replacement probe")
	default:
	}
	checkServing()
	must(t, m.ReconcileLegacyReplacements(ctx))
	select {
	case <-stalled.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("missing replacement did not enter the stalled NAS probe")
	}
	settled := map[contract.FileRef]bool{}
	for range 3 {
		result := waitLegacyProbe(t, stalled.done)
		if result.ref == missingCheckpoint {
			if code(result.err) != contract.CodeFileReconciliationPending {
				t.Fatalf("the absent checkpoint of the recoverable job should stay quarantined: %v", result.err)
			}
			continue
		}
		must(t, result.err)
		settled[result.ref] = true
	}
	if !settled[coldRef] || !settled[checkpoint] {
		t.Fatalf("independent cold copies did not settle: %+v", settled)
	}
	checkServing()
	got, err = blobs.Open(ctx, checkpoint)
	must(t, err)
	data, err = io.ReadAll(got)
	must(t, err)
	must(t, got.Close())
	if string(data) != checkpointBytes {
		t.Fatalf("reopened job's checkpoint read %q", data)
	}
	close(stalled.release)
	must(t, waitLegacyProbe(t, stalled.done).err)
	must(t, m.ReclaimFiles(ctx, func(_ context.Context, target SweepTarget) error {
		return fmt.Errorf("legacy verification authorized physical deletion of %s", target.Ref.SHA256)
	}))
	for _, ref := range refs {
		expired, err := m.FileExpired(ctx, ref.SHA256)
		if ref == missingCheckpoint {
			if code(err) != contract.CodeFileReconciliationPending {
				t.Fatalf("recoverable checkpoint status: %v", err)
			}
		} else {
			must(t, err)
		}
		_, indexed, err := m.IndexedFile(ref.SHA256)
		must(t, err)
		if expired != (ref == lost) || indexed == expired {
			t.Fatalf("file %s expired=%t indexed=%t", ref.SHA256, expired, indexed)
		}
	}
}

type legacyProbeResult struct {
	ref contract.FileRef
	err error
}

func waitLegacyProbe(t *testing.T, done <-chan legacyProbeResult) legacyProbeResult {
	t.Helper()
	select {
	case result := <-done:
		return result
	case <-time.After(5 * time.Second):
		t.Fatal("legacy probe did not finish")
		return legacyProbeResult{}
	}
}

type stalledLegacyRestore struct {
	*files.Store
	blocked          contract.FileRef
	entered, release chan struct{}
	done             chan legacyProbeResult
}

func (s stalledLegacyRestore) RestoreLegacyReplacement(ctx context.Context, ref contract.FileRef, allowCold bool, current func() (bool, error), settle func(bool) error) (bool, error) {
	if allowCold && ref == s.blocked {
		close(s.entered)
		select {
		case <-ctx.Done():
			return false, ctx.Err()
		case <-s.release:
		}
	}
	needsCold, err := s.Store.RestoreLegacyReplacement(ctx, ref, allowCold, current, settle)
	if allowCold {
		s.done <- legacyProbeResult{ref, err}
	}
	return needsCold, err
}

type observedFileExpiry struct {
	memberOwner
	turns   []fileExpiryTurn
	outputs int64
}

type fileExpiryTurn struct {
	hold           time.Duration
	pages, records int64
	steps          uint64
}

func (o *observedFileExpiry) Decide(ctx context.Context, term uint64, in command.Input, src *io.SectionReader, f command.Facts, background bool, fence func() error) (shared.Candidate, paged.Root, error) {
	if in.Op != command.CondemnFiles {
		return o.memberOwner.Decide(ctx, term, in, src, f, background, fence)
	}
	meter := paged.ReadMeter{Space: paged.Output}
	c, root, err := o.memberOwner.Decide(meter.Context(ctx), term, in, src, f, background, fence)
	o.turns = append(o.turns, fileExpiryTurn{
		hold: writerHold(c.Timing) - c.Timing.Sync, pages: meter.Pages.Load(), records: meter.Records.Load(), steps: c.Facts.Steps,
	})
	o.outputs += meter.SpaceRecords.Load() + meter.SpacePages.Load()
	return c, root, err
}

func TestMemberFileExpiryPreparesFanoutOnceOutsideWriter(t *testing.T) {
	t.Parallel()
	var smaller fileExpiryTurn
	if !t.Run("64 pieces", func(t *testing.T) {
		smaller = measureFileExpiry(t, 64)
	}) {
		return
	}
	t.Run("255 pieces", func(t *testing.T) {
		larger := measureFileExpiry(t, 255)
		if larger.pages > smaller.pages || larger.records > smaller.records || larger.steps > smaller.steps {
			t.Fatalf("more history increased writer work from %d pages, %d records, %d steps to %d pages, %d records, %d steps",
				smaller.pages, smaller.records, smaller.steps, larger.pages, larger.records, larger.steps)
		}
	})
}

func measureFileExpiry(t *testing.T, finished int) fileExpiryTurn {
	t.Helper()
	env := newEnv(t)
	// Populate several SQLite pages per piece while keeping both fan-out
	// sizes and the full comparison of custody visits.
	const outputs = 64
	last := ref(finished * outputs)
	_, err := env.q.db.Write(func(tx *store.Tx) error {
		parent := &store.Job{ID: "parent", Spec: spec("work"), State: contract.StateQueued, Queued: t0, WaitingSince: t0, Revision: 1}
		for i := range finished + 1 {
			id := fmt.Sprintf("piece%03d", i)
			child := &store.Job{ID: id, Spec: parent.Spec, State: contract.StatePaused, Queued: t0, Parent: parent.ID, Piece: id, Revision: 1}
			if i < finished {
				child.State, child.FinishedAt = contract.StateSucceeded, tptr(t0)
				child.Outputs = contract.FileManifest{}
				for j := range outputs {
					child.Outputs[fmt.Sprintf("out%03d", j)] = ref(i*outputs + j + 1)
				}
			}
			parent.Children = append(parent.Children, id)
			if err := tx.PutJob(child); err != nil {
				return err
			}
		}
		if err := tx.PutJob(parent); err != nil {
			return err
		}
		for i := range 2 * pruneBatch {
			f := store.File{FileRef: ref(finished*outputs + i + 1), Seen: t0}
			if err := tx.Put(store.Files, f.SHA256, f, t0.UnixNano()); err != nil {
				return err
			}
		}
		return tx.Put(store.Files, last.SHA256, store.File{FileRef: last, Seen: t0}, t0.UnixNano())
	})
	must(t, err)
	e, _, _ := migrateCommands(t, env)
	m := readMember(t, env, e)
	ctx := t.Context()
	must(t, m.SetSetting(ctx, "expiry-test", []byte("true")))
	env.clock.Advance(DefaultFileRetention + time.Hour)
	owner := &observedFileExpiry{memberOwner: m.memberOwner}
	m.memberOwner = owner
	meter := paged.ReadMeter{Space: paged.Output}
	must(t, m.ExpireFiles(meter.Context(ctx), env.clock.Now().Add(-DefaultFileRetention)))
	wantTurns := 2 * ((pruneBatch + pruneDecision - 1) / pruneDecision)
	if len(owner.turns) != wantTurns || owner.outputs != 0 {
		t.Fatalf("expiry used %d writer turns, want %d, and read %d outputs", len(owner.turns), wantTurns, owner.outputs)
	}
	// Each output has one metadata visit and one payload read. A second
	// custody pass would visit the entire retained fan-out again.
	outputCount := int64(finished * outputs)
	if got := meter.SpaceRecords.Load(); got < outputCount || got > outputCount+int64(finished)+1 {
		t.Fatalf("expiry scanned %d output records for %d files", got, outputCount)
	}
	var peak fileExpiryTurn
	for _, turn := range owner.turns {
		peak.hold = max(peak.hold, turn.hold)
		peak.pages = max(peak.pages, turn.pages)
		peak.records = max(peak.records, turn.records)
		peak.steps = max(peak.steps, turn.steps)
	}
	t.Logf("%d outputs, %d expiry turns: peak %d pages, %d directory records, %d steps, %s excluding durable sync",
		finished*outputs, len(owner.turns), peak.pages, peak.records, peak.steps, peak.hold)
	if peak.pages > pruneDecision || peak.records > 64*pruneDecision || peak.steps > 5*pruneDecision {
		t.Fatalf("expiry batch exceeded its writer budget: %d pages, %d directory records, %d steps",
			peak.pages, peak.records, peak.steps)
	}
	_, indexed, err := m.IndexedFile(last.SHA256)
	must(t, err)
	if !indexed {
		t.Fatal("expiry discarded an accepted output of the live fan-out")
	}
	_, indexed, err = m.IndexedFile(ref(finished*outputs + 2*pruneBatch).SHA256)
	must(t, err)
	if indexed {
		t.Fatal("expiry skipped unheld files after the first batch")
	}
	return peak
}

func TestMemberFileExpiryRechecksResumedCustody(t *testing.T) {
	t.Parallel()
	env := newEnv(t)
	ctx := t.Context()
	marker := ref(1)
	env.blobs.add(marker)
	must(t, env.q.FileStored(ctx, marker))
	_, err := env.q.db.Write(func(tx *store.Tx) error {
		return tx.PutJob(&store.Job{ID: "recoverable", Spec: spec("checkpoint"), State: contract.StateFailed,
			Diagnostic: "infrastructure_retries_exhausted", FinishedAt: tptr(t0), Queued: t0, Revision: 1,
			Checkpoint: &store.Checkpoint{Generation: 1, Marker: marker}})
	})
	must(t, err)
	e, _, _ := migrateCommands(t, env)
	m := readMember(t, env, e)
	must(t, m.SetSetting(ctx, "expiry-race-test", []byte("true")))
	env.clock.Advance(DefaultFileRetention + time.Hour)
	before := env.clock.Now().Add(-DefaultFileRetention)
	expiry := fileExpiry{Cutoff: before.UnixNano()}
	must(t, m.bulkRead(ctx, func(v *paged.View) error {
		var err error
		expiry.Custody, err = fileCustodyDigest(v)
		if err != nil {
			return err
		}
		held, err := readFileCustody(v)
		if err != nil {
			return err
		}
		items, _, err := scanFileExpiry(v, paged.Key{}, before, held)
		if err != nil {
			return err
		}
		if len(items) != 1 || items[0].File.FileRef != marker {
			t.Fatalf("prepared expiry did not select the checkpoint: %+v", items)
		}
		expiry.Items = items
		return nil
	}))
	// Resume wins admission after the expiry snapshot was prepared.
	job, err := m.Resume(ctx, "recoverable", contract.ResumeJobRequest{})
	must(t, err)
	if job.State != contract.StateQueued {
		t.Fatalf("resume left the job %s", job.State)
	}
	if err := m.expireFileRequest(ctx, command.CondemnFiles, expiry, expiry.Items); !errors.Is(err, errFileCustodyMoved) {
		t.Fatalf("admitting the old expiry snapshot returned %v", err)
	}
	must(t, m.ExpireFiles(ctx, before))
	_, indexed, err := m.IndexedFile(marker.SHA256)
	must(t, err)
	if !indexed {
		t.Fatal("expiry removed the checkpoint after the job resumed")
	}
}

func expiryFixture(t *testing.T, count int) (*Member, time.Time) {
	t.Helper()
	env := newEnv(t)
	_, err := env.q.db.Write(func(tx *store.Tx) error {
		for i := 1; i <= count; i++ {
			file := store.File{FileRef: ref(i), Seen: t0}
			if err := tx.Put(store.Files, file.SHA256, file, t0.UnixNano()); err != nil {
				return err
			}
		}
		return nil
	})
	must(t, err)
	e, _, _ := migrateCommands(t, env)
	m := readMember(t, env, e)
	must(t, m.SetSetting(t.Context(), "expiry-test", []byte("true")))
	env.clock.Advance(DefaultFileRetention + time.Hour)
	return m, env.clock.Now().Add(-DefaultFileRetention)
}

type interruptedFileExpiry struct {
	memberOwner
	err        error
	dispatched bool
}

func (o *interruptedFileExpiry) Decide(ctx context.Context, term uint64, in command.Input, src *io.SectionReader, f command.Facts, background bool, fence func() error) (shared.Candidate, paged.Root, error) {
	if in.Op == command.CondemnFiles {
		if o.dispatched {
			return shared.Candidate{}, paged.Root{}, o.err
		}
		o.dispatched = true
	}
	return o.memberOwner.Decide(ctx, term, in, src, f, background, fence)
}

func TestMemberReclaimsCommittedBatchAfterExpiryFails(t *testing.T) {
	t.Parallel()
	m, before := expiryFixture(t, 2*pruneDecision)
	ctx := t.Context()
	interrupted := errors.New("interrupted expiry")
	m.memberOwner = &interruptedFileExpiry{memberOwner: m.memberOwner, err: interrupted}
	if err := m.ExpireFiles(ctx, before); !errors.Is(err, interrupted) {
		t.Fatalf("expiry returned %v, want interrupted scan", err)
	}
	select {
	case <-m.FileReclaimWake():
	default:
		t.Fatal("committed prefix did not wake physical reclaim")
	}
	index := m.exec.data.Current().Index
	removed := 0
	must(t, m.ReclaimFiles(ctx, func(_ context.Context, target SweepTarget) error {
		removed++
		return nil
	}))
	if removed != pruneDecision || m.exec.data.Current().Index != index+1 {
		t.Fatalf("removed %d files in %d reclaim turns, want %d in one turn",
			removed, m.exec.data.Current().Index-index, pruneDecision)
	}
	must(t, m.ReclaimFiles(ctx, func(context.Context, SweepTarget) error {
		return errors.New("reclaim did not acknowledge its committed batch")
	}))
}

func TestMemberCheckinTailDuringFileExpiryAndReclaim(t *testing.T) {
	const files, samples = 512, 120
	m, before := expiryFixture(t, files)
	m.cluster = "expiry-backlog"
	ctx, cancel := context.WithCancel(t.Context())
	var background sync.WaitGroup
	defer background.Wait()
	defer cancel()
	expired, reclaimed := make(chan error, 1), make(chan error, 1)
	background.Go(func() { expired <- m.ExpireFiles(ctx, before) })
	select {
	case <-m.FileReclaimWake():
	case err := <-expired:
		t.Fatalf("expiry never woke reclaim: %v", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	removed := 0
	background.Go(func() {
		for {
			err := m.ReclaimFiles(ctx, func(context.Context, SweepTarget) error {
				removed++
				return nil
			})
			if err != nil || removed == files {
				reclaimed <- err
				return
			}
			select {
			case <-ctx.Done():
				reclaimed <- ctx.Err()
				return
			case <-m.FileReclaimWake():
			}
		}
	})
	var latency []time.Duration
	for round := uint64(1); round <= samples; round++ {
		report := workerRound(round)
		report.Sample.At = m.clock.Now()
		backlogged := len(expired) == 0 && len(reclaimed) == 0
		start := time.Now()
		_, err := m.Checkin(ctx, report)
		must(t, err)
		if backlogged {
			latency = append(latency, time.Since(start))
		}
	}
	must(t, <-expired)
	must(t, <-reclaimed)
	if len(latency) < 20 {
		t.Fatalf("only %d check-ins overlapped both backlogs", len(latency))
	}
	slices.Sort(latency)
	p99 := latency[(99*len(latency)+99)/100-1]
	t.Logf("%d check-ins during %d expiries and reclaims: p99 %s, max %s", len(latency), files, p99, latency[len(latency)-1])
}

type writerWaitContext struct {
	context.Context
	waiting chan struct{}
}

func (c writerWaitContext) Done() <-chan struct{} {
	select {
	case c.waiting <- struct{}{}:
	default:
	}
	return c.Context.Done()
}

func TestDecisionWriterAdmitsWaitingForegroundFirst(t *testing.T) {
	t.Parallel()
	var writer decisionWriter
	ctx := t.Context()
	must(t, writer.acquire(ctx, false))
	admitted := make(chan bool, 2)
	for _, background := range []bool{true, false} {
		waiting := make(chan struct{}, 1)
		go func() {
			if err := writer.acquire(writerWaitContext{ctx, waiting}, background); err != nil {
				return
			}
			admitted <- background
			writer.release()
		}()
		<-waiting
	}
	writer.release()
	if <-admitted || !<-admitted {
		t.Fatal("a queued background turn passed waiting foreground work")
	}
}

type blockedLegacyProbes struct {
	contract.Blobs
	entered chan struct{}
	release chan struct{}
}

func (p blockedLegacyProbes) RestoreLegacyReplacement(ctx context.Context, _ contract.FileRef, allowCold bool, _ func() (bool, error), _ func(bool) error) (bool, error) {
	if !allowCold {
		return true, nil
	}
	p.entered <- struct{}{}
	select {
	case <-ctx.Done():
		return false, ctx.Err()
	case <-p.release:
		return false, nil
	}
}

func TestMemberBoundsLegacyNASProbes(t *testing.T) {
	t.Parallel()
	m, _ := expiryFixture(t, 0)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	probes := blockedLegacyProbes{
		entered: make(chan struct{}, legacyProbeSlots+2),
		release: make(chan struct{}),
	}
	m.config.Blobs = probes
	base := m.exec.data.Current()
	next := base.Position
	next.Index++
	next.Sequence++
	must(t, m.exec.data.Update(ctx, base, next, func(b *paged.Batch) error {
		for i := 1; i <= legacyProbeSlots+2; i++ {
			file := ref(i)
			if err := putJSON(b, fileKey(legacyReplacement, file.SHA256), sweepItem{File: store.File{FileRef: file}}); err != nil {
				return err
			}
		}
		return nil
	}))
	must(t, m.ReconcileLegacyReplacements(ctx))
	for range legacyProbeSlots {
		<-probes.entered
	}
	must(t, m.ReconcileLegacyReplacements(ctx))
	if got := len(m.legacySlots); got != legacyProbeSlots {
		t.Fatalf("reconciliation admitted %d workers, want %d", got, legacyProbeSlots)
	}
	select {
	case <-probes.entered:
		t.Fatal("another NAS probe ran while every slot was occupied")
	default:
	}
	// Unblocking one worker starts a different digest while the others
	// remain stalled.
	probes.release <- struct{}{}
	<-probes.entered
	close(probes.release)
	<-probes.entered
}
