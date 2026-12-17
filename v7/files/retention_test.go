package files

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"maps"
	"net/http"
	"os"
	"path/filepath"
	"sync/atomic"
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
	if err := Sweep(ctx, q, side.store, 72*time.Hour, clock); err != nil {
		t.Fatal(err)
	}
	if ok, _ := side.store.Stat(ctx, orphan); !ok {
		t.Fatal("removed inside retention")
	}

	clock.Advance(2 * time.Hour) // 73 hours
	if err := Sweep(ctx, q, side.store, 72*time.Hour, clock); err != nil {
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
	if err := Sweep(ctx, q, side.store, 0, clock); err != nil {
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

func TestMirrorCopiesAcceptedCheckpointsToTheNAS(t *testing.T) {
	ctx := context.Background()
	side := newQueueSide(t)
	nas := t.TempDir()
	put := func(data string) contract.FileRef {
		ref := refOf([]byte(data))
		if err := side.store.Put(ctx, bytesReader(data), ref); err != nil {
			t.Fatal(err)
		}
		return ref
	}
	budget := NewNASCopyBudget(0, contract.SystemClock{})
	m := NewMirror(side.store, nas, contract.SystemClock{}, budget)
	free := uint64(4096)
	m.floor = 1024
	m.disk = func() (uint64, uint64, error) { return free, 4096, nil }
	job := contract.Job{ID: "job-1", State: contract.StateRunning,
		ResumeFiles: &contract.FileCheckpoint{Generation: 1, Files: contract.FileManifest{"generation-1/state.bin": put("one")}}}
	if err := m.Pass(ctx, contract.View{Jobs: []contract.Job{job}}); err != nil {
		t.Fatal(err)
	}
	job.ResumeFiles = &contract.FileCheckpoint{Generation: 2, Files: contract.FileManifest{"generation-2/state.bin": put("two")}}
	root := filepath.Join(nas, "checkpoints", "job-1")
	marker := filepath.Join(root, "checkpoint.json")
	prior, err := os.ReadFile(marker)
	if err != nil {
		t.Fatal(err)
	}

	// A concurrent cold copy has reserved all but two of the bytes above
	// the floor. Leave the previous mirror intact and retry on recovery.
	release, err := budget.reserve(free-m.floor-2, m.floor, m.disk)
	if err != nil {
		t.Fatal(err)
	}
	err = m.Pass(ctx, contract.View{Jobs: []contract.Job{job}})
	release()
	if !errors.Is(err, ErrNoRoom) {
		t.Fatalf("mirror at the shared floor: %v", err)
	}
	alerts := m.Alerts(m.clock.Now())
	wantSpace := contract.VolumeFloor{FreeBytes: free, FloorBytes: m.floor}
	if len(alerts) != 1 || alerts[0].Code != contract.AlertCheckpointMirrorHeldByFloor ||
		alerts[0].VolumeFloor == nil || *alerts[0].VolumeFloor != wantSpace {
		t.Fatalf("mirror floor status = %+v, want %+v", alerts, wantSpace)
	}
	if data, err := os.ReadFile(marker); err != nil || !bytes.Equal(data, prior) {
		t.Fatalf("previous mirror marker changed: %q, %v", data, err)
	}
	if _, err := os.Stat(filepath.Join(root, "generation-2")); !os.IsNotExist(err) {
		t.Fatalf("write started without space: %v", err)
	}
	if err := m.Pass(ctx, contract.View{Jobs: []contract.Job{job}}); err != nil {
		t.Fatal(err)
	}
	if got, _ := os.ReadFile(filepath.Join(root, "generation-2", "state.bin")); string(got) != "two" {
		t.Fatalf("mirrored %q", got)
	}
	if _, err := os.Stat(filepath.Join(root, "generation-1")); !os.IsNotExist(err) {
		t.Fatal("the older generation stayed on the NAS")
	}
	var cp contract.FileCheckpoint
	data, _ := os.ReadFile(filepath.Join(root, "checkpoint.json"))
	if json.Unmarshal(data, &cp) != nil || cp.Generation != 2 {
		t.Fatalf("checkpoint.json %s", data)
	}
	job.State, job.FilesExpired = contract.StateSucceeded, true
	if err := m.Pass(ctx, contract.View{Jobs: []contract.Job{job}}); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(root); !os.IsNotExist(err) {
		t.Fatal("an expired job's mirror stayed")
	}
}

func TestMirrorRecoversMissingRootAfterMountCheck(t *testing.T) {
	ctx := t.Context()
	side := newQueueSide(t)
	ref := refOf([]byte("state"))
	if err := side.store.Put(ctx, bytesReader("state"), ref); err != nil {
		t.Fatal(err)
	}
	mount := t.TempDir()
	root := filepath.Join(mount, "recovered", "mirror")
	m := NewMirror(side.store, root, contract.SystemClock{}, nil)
	m.floor = 1
	wrongMount := errors.New("wrong mount")
	mounted := false
	m.disk = func() (uint64, uint64, error) {
		return mirrorVolumeUsage(root, mount, func(_ *os.Root, path, configured string) error {
			if configured != mount || (path != mount && path != root) {
				t.Fatalf("probed path %q on mount %q", path, configured)
			}
			if !mounted {
				return wrongMount
			}
			return nil
		})
	}
	job := contract.Job{ID: "job-1", State: contract.StateRunning,
		ResumeFiles: &contract.FileCheckpoint{Generation: 1, Files: contract.FileManifest{"generation-1/state.bin": ref}}}
	view := contract.View{Jobs: []contract.Job{job}}

	if err := m.Pass(ctx, view); !errors.Is(err, wrongMount) {
		t.Fatalf("pass on wrong mount: %v", err)
	}
	if _, err := os.Stat(root); !os.IsNotExist(err) {
		t.Fatalf("mirror root created on wrong mount: %v", err)
	}
	mounted = true
	if err := m.Pass(ctx, view); err != nil {
		t.Fatal(err)
	}
	if data, err := os.ReadFile(filepath.Join(root, "checkpoints", job.ID, "generation-1", "state.bin")); err != nil || string(data) != "state" {
		t.Fatalf("recovered mirror file = %q, %v", data, err)
	}
}

func TestMirrorRetriesOnlyUnverifiedFiles(t *testing.T) {
	ctx := t.Context()
	side := newQueueSide(t)
	nas := t.TempDir()
	clock := advancingCopyClock{contract.NewFakeClock(time.Now())}
	budget := NewNASCopyBudget(1<<20, clock)
	m := NewMirror(side.store, nas, clock, budget)
	const readyName, missingName = "generation-1/ready", "generation-1/missing"
	ready := make([]byte, 128<<10)
	missing := []byte("unavailable checkpoint data")
	corrupt := bytes.Repeat([]byte{1}, len(missing))
	readyRef, missingRef := refOf(ready), refOf(missing)
	checkpoint := &contract.FileCheckpoint{Generation: 1, Files: contract.FileManifest{readyName: readyRef, missingName: missingRef}}
	view := contract.View{Jobs: []contract.Job{{ID: "job-1", State: contract.StateRunning, ResumeFiles: checkpoint}}}
	dir := filepath.Join(nas, "checkpoints", "job-1")
	readyPath := filepath.Join(dir, filepath.FromSlash(readyName))
	marker := filepath.Join(dir, "checkpoint.json")
	missingPath := filepath.Join(dir, filepath.FromSlash(missingName))
	writeFile(t, readyPath, ready)
	writeFile(t, missingPath, corrupt)
	writeFile(t, marker, []byte("incomplete"))
	if err := m.Pass(ctx, view); err == nil {
		t.Fatal("mirror reported a complete repair with a missing file")
	}
	first := budget.next
	if first.IsZero() {
		t.Fatal("mirror did not meter verification of the surviving NAS file")
	}
	for range 3 {
		if err := m.Pass(ctx, view); err == nil {
			t.Fatal("mirror reported a complete repair with a missing file")
		}
		if budget.next != first {
			t.Fatal("retry rehashed an unchanged healthy or corrupt NAS file")
		}
	}
	if err := side.store.Put(ctx, bytes.NewReader(missing), missingRef); err != nil {
		t.Fatal(err)
	}
	if err := m.Pass(ctx, view); err != nil {
		t.Fatal(err)
	}
	if got, err := os.ReadFile(missingPath); err != nil || !bytes.Equal(got, missing) {
		t.Fatalf("corrupt NAS file was not repaired: %q, %v", got, err)
	}
	var complete contract.FileCheckpoint
	raw, err := os.ReadFile(marker)
	if err != nil || json.Unmarshal(raw, &complete) != nil || !maps.Equal(complete.Files, checkpoint.Files) {
		t.Fatalf("completed marker = %s, %v", raw, err)
	}
}

// viewQueue serves one fixed view and an event stream that stays silent, so
// any pass after the first is the mirror's own retry.
type viewQueue struct {
	contract.Queue
	v contract.View
}

func (q viewQueue) View(context.Context) (contract.View, error) { return q.v, nil }
func (q viewQueue) Events(context.Context, uint64) (contract.EventStream, error) {
	return contract.EventStream{Events: make(chan contract.Event)}, nil
}

// A failing NAS shows in status and is retried on the mirror's own timer,
// with no job change to prompt it; a clean pass clears the alert.
func TestMirrorFailureIsShownAndRetriedWithoutAJobChange(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	side := newQueueSide(t)
	ref := refOf([]byte("state"))
	if err := side.store.Put(ctx, bytesReader("state"), ref); err != nil {
		t.Fatal(err)
	}
	nas := filepath.Join(t.TempDir(), "nas")
	writeFile(t, nas, nil) // a file where the mount should be: every write fails
	clock := contract.NewFakeClock(time.Now())
	m := NewMirror(side.store, nas, clock, nil)
	job := contract.Job{ID: "job-1", State: contract.StateRunning,
		ResumeFiles: &contract.FileCheckpoint{Generation: 1, Files: contract.FileManifest{"generation-1/state.bin": ref}}}
	ran := make(chan error, 1)
	go func() { ran <- m.Run(ctx, viewQueue{v: contract.View{Jobs: []contract.Job{job}}}) }()

	eventually(t, "the failure in status", func() bool {
		a := m.Alerts(clock.Now())
		return len(a) == 1 && a[0].Code == "checkpoint_mirror_failing"
	})
	if err := os.Remove(nas); err != nil {
		t.Fatal(err)
	}
	mirrored := filepath.Join(nas, "checkpoints", "job-1", "checkpoint.json")
	eventually(t, "the retry", func() bool {
		clock.Advance(mirrorRetry)
		_, err := os.Stat(mirrored)
		return err == nil && len(m.Alerts(clock.Now())) == 0
	})
	cancel()
	if err := <-ran; err != nil {
		t.Fatal(err)
	}
}

// refusingQueue refuses its first reads, as a busy queue does when its read
// slots are full.
type refusingQueue struct {
	viewQueue
	events  chan contract.Event
	refuses atomic.Int32
}

func (q *refusingQueue) View(ctx context.Context) (contract.View, error) {
	if q.refuses.Add(-1) >= 0 {
		return contract.View{}, errors.New("paged: admission limit reached: read slots full")
	}
	return q.viewQueue.View(ctx)
}

func (q *refusingQueue) Events(context.Context, uint64) (contract.EventStream, error) {
	return contract.EventStream{Events: q.events}, nil
}

func TestMirrorFloorIgnoresJobEventsUntilRetry(t *testing.T) {
	ctx := t.Context()
	clock := contract.NewFakeClock(time.Now())
	m := NewMirror(nil, t.TempDir(), clock, nil)
	m.floor = 1024
	probes := 0
	m.disk = func() (uint64, uint64, error) {
		probes++
		return 512, 4096, nil
	}
	view := contract.View{Jobs: []contract.Job{
		{ID: "one", State: contract.StateRunning, ResumeFiles: &contract.FileCheckpoint{Generation: 1,
			Files: contract.FileManifest{"generation-1/one": refOf([]byte("one")), "generation-1/two": refOf([]byte("two"))}}},
		{ID: "two", State: contract.StateRunning, ResumeFiles: &contract.FileCheckpoint{Generation: 1,
			Files: contract.FileManifest{"generation-1/one": refOf([]byte("three"))}}},
	}}
	events := make(chan contract.Event, 4)
	for range cap(events) {
		events <- contract.Event{Kind: "job"}
	}
	close(events)
	queue := &refusingQueue{viewQueue: viewQueue{v: view}, events: events}
	if err := m.watch(ctx, queue, nil); err == nil {
		t.Fatal("a closed event stream should end the subscription")
	}
	if probes != 1 {
		t.Fatalf("floor sampled %d times across missing files and job events, want 1", probes)
	}
}

// On Dec 14 a refused read ended the mirror, which took the queue down.
// Reads are refused most right after a restart, so the queue crash-looped.
func TestMirrorOutlastsRefusedReads(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	side := newQueueSide(t)
	ref := refOf([]byte("state"))
	if err := side.store.Put(ctx, bytesReader("state"), ref); err != nil {
		t.Fatal(err)
	}
	nas := t.TempDir()
	clock := contract.NewFakeClock(time.Now())
	m := NewMirror(side.store, nas, clock, nil)
	job := contract.Job{ID: "job-1", State: contract.StateRunning,
		ResumeFiles: &contract.FileCheckpoint{Generation: 1, Files: contract.FileManifest{"generation-1/state.bin": ref}}}
	q := &refusingQueue{viewQueue: viewQueue{v: contract.View{Jobs: []contract.Job{job}}}, events: make(chan contract.Event, 1)}
	q.refuses.Store(2)
	ran := make(chan error, 1)
	go func() { ran <- m.Run(ctx, q) }()
	mirrored := filepath.Join(nas, "checkpoints", "job-1", "checkpoint.json")
	eventually(t, "a pass after the refused start", func() bool {
		select {
		case err := <-ran:
			t.Fatalf("mirror ended on a refused read: %v", err)
		default:
		}
		clock.Advance(mirrorRetry)
		_, err := os.Stat(mirrored)
		return err == nil
	})
	q.refuses.Store(1)
	q.events <- contract.Event{Kind: "job"}
	eventually(t, "the refused refresh retried", func() bool {
		select {
		case err := <-ran:
			t.Fatalf("mirror ended on a refused read: %v", err)
		default:
		}
		clock.Advance(mirrorRetry)
		return q.refuses.Load() == -1
	})
	cancel()
	if err := <-ran; err != nil {
		t.Fatal(err)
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

type endedMirrorQueue struct {
	viewQueue
	subscribed atomic.Bool
}

func (q *endedMirrorQueue) View(ctx context.Context) (contract.View, error) {
	if !q.subscribed.Load() {
		return contract.View{}, nil
	}
	return q.viewQueue.View(ctx)
}

func (q *endedMirrorQueue) Events(context.Context, uint64) (contract.EventStream, error) {
	events := make(chan contract.Event)
	if q.subscribed.Swap(true) {
		return contract.EventStream{Events: events}, nil
	}
	ended := make(chan error, 1)
	ended <- errors.New("event index read failed")
	close(ended)
	close(events)
	return contract.EventStream{Events: events, Errors: ended}, nil
}

func TestMirrorRecoversFromFailedSubscription(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	side := newQueueSide(t)
	ref := refOf([]byte("state"))
	if err := side.store.Put(ctx, bytesReader("state"), ref); err != nil {
		t.Fatal(err)
	}
	job := contract.Job{ID: "job-1", State: contract.StateRunning,
		ResumeFiles: &contract.FileCheckpoint{Generation: 1, Files: contract.FileManifest{"generation-1/state.bin": ref}}}
	q := &endedMirrorQueue{viewQueue: viewQueue{v: contract.View{Seq: 1, Jobs: []contract.Job{job}}}}
	clock, nas := contract.NewFakeClock(time.Now()), t.TempDir()
	m := NewMirror(side.store, nas, clock, nil)
	done := make(chan error, 1)
	go func() { done <- m.Run(ctx, q) }()
	eventually(t, "the event failure in status", func() bool {
		alerts := m.Alerts(clock.Now())
		return len(alerts) == 1 && alerts[0].Code == "checkpoint_mirror_failing"
	})
	eventually(t, "the checkpoint from the new view", func() bool {
		clock.Advance(mirrorRetry)
		_, err := os.Stat(filepath.Join(nas, "checkpoints", job.ID, "checkpoint.json"))
		return err == nil && len(m.Alerts(clock.Now())) == 0
	})
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}
