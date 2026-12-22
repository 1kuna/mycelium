package files

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/localfs"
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
	m.disk = func(*os.Root) (uint64, uint64, error) { return free, 4096, nil }
	job := contract.Job{ID: "job-1", State: contract.StateRunning,
		ResumeFiles: &contract.FileCheckpoint{Generation: 1, Files: contract.FileManifest{"generation-1/state.bin": put("one")}}}
	if err := m.Pass(ctx, contract.View{Jobs: []contract.Job{job}}); err != nil {
		t.Fatal(err)
	}
	job.ResumeFiles = &contract.FileCheckpoint{Generation: 2, Files: contract.FileManifest{"generation-2/state.bin": put("two")}}
	root := filepath.Join(nas, "mycelium-checkpoint-mirror", "job-1")
	marker := filepath.Join(root, "checkpoint.json")
	prior, err := os.ReadFile(marker)
	if err != nil {
		t.Fatal(err)
	}

	// A concurrent cold copy leaves room for the blob alone, but no
	// room for the new marker. Keep the previous generation intact.
	release, err := m.space.reserve(free-m.floor-3, m.floor, func() (uint64, uint64, error) { return m.disk(nil) })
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
		alerts[0].VolumeFloor == nil || alerts[0].VolumeFloor.FreeBytes != wantSpace.FreeBytes ||
		alerts[0].VolumeFloor.FloorBytes != wantSpace.FloorBytes {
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
	mount := filepath.Clean(t.TempDir()) // a TMPDIR ending in a slash leaves "//" in the raw name
	root := filepath.Join(mount, "recovered", "mirror")
	m := NewMirror(side.store, root, contract.SystemClock{}, nil)
	(&ColdTier{mount: mount, floor: 1}).GuardMirror(m)
	wrongMount := errors.New("wrong mount")
	mounted := false
	m.checkMount = func(_ *os.Root, path, configured string) error {
		if configured != mount || (path != mount && path != filepath.Dir(root) && path != root) {
			t.Fatalf("probed path %q on mount %q", path, configured)
		}
		if !mounted {
			return wrongMount
		}
		return nil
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
	file := filepath.Join("mycelium-checkpoint-mirror", job.ID, "generation-1", "state.bin")
	if data, err := os.ReadFile(filepath.Join(root, file)); err != nil || string(data) != "state" {
		t.Fatalf("recovered mirror file = %q, %v", data, err)
	}
	if err := m.Pass(ctx, view); err != nil {
		t.Fatal(err)
	}
	if m.done[job.ID] != 1 || m.checkpoints == nil {
		t.Fatal("expected the completed generation to be cached")
	}

	if err := os.Rename(root, filepath.Join(mount, "detached")); err != nil {
		t.Fatal(err)
	}
	if err := m.Pass(ctx, view); err != nil {
		t.Fatal(err)
	}
	if data, err := os.ReadFile(filepath.Join(root, file)); err != nil || string(data) != "state" {
		t.Fatalf("same generation after the mirror root disappeared = %q, %v", data, err)
	}
	if err := m.Pass(ctx, view); err != nil {
		t.Fatal(err)
	}
	checkpoints := filepath.Join(root, "mycelium-checkpoint-mirror")
	if err := os.Rename(checkpoints, filepath.Join(mount, "old-checkpoints")); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(checkpoints, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := m.Pass(ctx, view); err != nil {
		t.Fatal(err)
	}
	if data, err := os.ReadFile(filepath.Join(root, file)); err != nil || string(data) != "state" {
		t.Fatalf("same generation on a replacement checkpoint directory = %q, %v", data, err)
	}
	if err := os.RemoveAll(filepath.Join(checkpoints, job.ID)); err != nil {
		t.Fatal(err)
	}
	if err := m.Pass(ctx, view); err != nil {
		t.Fatal(err)
	}
	if data, err := os.ReadFile(filepath.Join(root, file)); err != nil || string(data) != "state" {
		t.Fatalf("same generation after removing only the job directory = %q, %v", data, err)
	}
}

func TestMirrorWritesStayOnVerifiedDirectoryAfterSwap(t *testing.T) {
	ctx := t.Context()
	side := newQueueSide(t)
	mount := t.TempDir()
	nas, detached := filepath.Join(mount, "mounted"), filepath.Join(mount, "detached")
	if err := os.Mkdir(nas, 0o755); err != nil {
		t.Fatal(err)
	}
	m := NewMirror(side.store, nas, contract.SystemClock{}, nil)
	(&ColdTier{mount: nas, floor: 1}).GuardMirror(m)
	checked := false
	m.checkMount = func(root *os.Root, path, mount string) error {
		checked = true
		return checkVolume(root, path, "") // verify the actual handle, using a plain test directory
	}
	swapped := false
	m.disk = func(root *os.Root) (uint64, uint64, error) {
		if !checked {
			t.Fatal("space sampled before mount verification")
		}
		if !swapped {
			if err := os.Rename(nas, detached); err != nil {
				t.Fatal(err)
			}
			if err := os.Mkdir(nas, 0o755); err != nil {
				t.Fatal(err)
			}
			swapped = true
		}
		return coldUsage(root)
	}
	job := checkpointMirrorJob(t, side.store, "job", "state")
	if err := m.Pass(ctx, contract.View{Jobs: []contract.Job{job}}); err != nil {
		t.Fatal(err)
	}
	if entries, err := os.ReadDir(nas); err != nil || len(entries) != 0 {
		t.Fatalf("replacement path was used: %v, %v", entries, err)
	}
	oldJob := filepath.Join(detached, "mycelium-checkpoint-mirror", job.ID)
	if data, err := os.ReadFile(filepath.Join(oldJob, "generation-1", "state.bin")); err != nil || string(data) != "state" {
		t.Fatalf("verified directory got %q, %v", data, err)
	}
	if _, err := os.Stat(filepath.Join(oldJob, "checkpoint.json")); err != nil {
		t.Fatalf("marker was not published on the verified directory: %v", err)
	}
}

func checkpointMirrorJob(t *testing.T, store *Store, job, data string) contract.Job {
	t.Helper()
	ref := refOf([]byte(data))
	if err := store.Put(t.Context(), bytesReader(data), ref); err != nil {
		t.Fatal(err)
	}
	return contract.Job{ID: job, State: contract.StateRunning,
		ResumeFiles: &contract.FileCheckpoint{Generation: 1, Files: contract.FileManifest{"generation-1/state.bin": ref}}}
}

type mirrorCheckpointReader func(context.Context, string, int64) (*contract.FileCheckpoint, error)

func (read mirrorCheckpointReader) CheckpointForMirror(ctx context.Context, id string, generation int64) (*contract.FileCheckpoint, error) {
	return read(ctx, id, generation)
}

func TestMirrorRestartPublishesNewGenerationsBeforeRechecks(t *testing.T) {
	ctx := t.Context()
	side := newQueueSide(t)
	nas := t.TempDir()
	clock := contract.SystemClock{}
	old := checkpointMirrorJob(t, side.store, "first", "old")
	other := checkpointMirrorJob(t, side.store, "second", "other")
	fresh := checkpointMirrorJob(t, side.store, "fresh", "new")
	m := NewMirror(side.store, nas, clock, nil)
	if err := m.Pass(ctx, contract.View{Jobs: []contract.Job{old, other}}); err != nil {
		t.Fatal(err)
	}
	m = NewMirror(side.store, nas, clock, nil)
	view := contract.View{Jobs: []contract.Job{old, other, fresh}}
	checkpoints := map[string]*contract.FileCheckpoint{old.ID: old.ResumeFiles, other.ID: other.ResumeFiles, fresh.ID: fresh.ResumeFiles}
	for i := range view.Jobs {
		view.Jobs[i].ResumeFiles = &contract.FileCheckpoint{Generation: 1}
	}
	var read []string
	reader := mirrorCheckpointReader(func(_ context.Context, id string, _ int64) (*contract.FileCheckpoint, error) {
		read = append(read, id)
		if id != fresh.ID {
			if _, err := os.Stat(filepath.Join(nas, "mycelium-checkpoint-mirror", fresh.ID, "checkpoint.json")); err != nil {
				t.Fatalf("new generation was not published before checking %s: %v", id, err)
			}
		}
		return checkpoints[id], nil
	})
	if err := m.passView(ctx, view, reader, func() bool { return true }); err != nil {
		t.Fatal(err)
	}
	if got := strings.Join(read, ","); got != "fresh,first" {
		t.Fatalf("rechecks did not yield to new queue events: %s", got)
	}
	if err := m.passView(ctx, view, reader, nil); err != nil {
		t.Fatal(err)
	}
	if got := strings.Join(read, ","); got != "fresh,first,second" {
		t.Fatalf("rechecks did not resume: %s", got)
	}
}

func TestMirrorFloorHoldDoesNotHideSourceFailure(t *testing.T) {
	side := newQueueSide(t)
	m := NewMirror(side.store, t.TempDir(), contract.SystemClock{}, nil)
	m.floor = 1024
	probes := 0
	m.disk = func(*os.Root) (uint64, uint64, error) {
		probes++
		if probes == 1 {
			return 4096, 4096, nil
		}
		return 512, 4096, nil
	}
	held := checkpointMirrorJob(t, side.store, "held", "state")
	unavailable := contract.Job{ID: "unavailable", State: contract.StateRunning,
		ResumeFiles: &contract.FileCheckpoint{Generation: 1, Files: contract.FileManifest{"generation-1/state.bin": refOf([]byte("absent"))}}}
	if err := m.Pass(t.Context(), contract.View{Jobs: []contract.Job{unavailable, held}}); !errors.Is(err, ErrNoRoom) {
		t.Fatalf("pass = %v, want floor hold", err)
	}
	alerts := m.Alerts(m.clock.Now())
	if len(alerts) != 2 || alerts[0].Code != contract.AlertCheckpointMirrorHeldByFloor ||
		alerts[1].Code != contract.AlertCheckpointMirrorFailing {
		t.Fatalf("expected independent hold and error, got %+v", alerts)
	}
}

func TestMirrorRetainsSourceFailureAcrossFloorRetries(t *testing.T) {
	side := newQueueSide(t)
	clock := contract.NewFakeClock(time.Now())
	m := NewMirror(side.store, t.TempDir(), clock, nil)
	m.floor = 1024
	free := uint64(4096)
	m.disk = func(*os.Root) (uint64, uint64, error) { return free, 4096, nil }
	held := checkpointMirrorJob(t, side.store, "held", "state")
	const contents = "unavailable source"
	ref := refOf([]byte(contents))
	unavailable := contract.Job{ID: "unavailable", State: contract.StateRunning,
		ResumeFiles: &contract.FileCheckpoint{Generation: 1, Files: contract.FileManifest{"generation-1/state.bin": ref}}}
	view := contract.View{Jobs: []contract.Job{held, unavailable}}
	if err := m.Pass(t.Context(), contract.View{Jobs: []contract.Job{unavailable}}); err == nil {
		t.Fatal("expected a missing source failure")
	}
	first := clock.Now()
	clock.Advance(time.Minute)
	free = 512
	if err := m.Pass(t.Context(), view); !errors.Is(err, ErrNoRoom) {
		t.Fatalf("retry = %v, want floor hold", err)
	}
	alerts := m.Alerts(clock.Now())
	if len(alerts) != 2 || alerts[0].Code != contract.AlertCheckpointMirrorHeldByFloor ||
		alerts[1].Code != contract.AlertCheckpointMirrorFailing || !alerts[1].Since.Equal(first) {
		t.Fatalf("floor retry lost the outstanding failure: %+v", alerts)
	}
	if err := side.store.Put(t.Context(), bytesReader(contents), ref); err != nil {
		t.Fatal(err)
	}
	free = 4096
	if err := m.Pass(t.Context(), view); err != nil {
		t.Fatal(err)
	}
	if alerts := m.Alerts(clock.Now()); len(alerts) != 0 {
		t.Fatalf("alerts after both jobs reconciled: %+v", alerts)
	}
}

func TestMirrorPrunesSupersededPartialBeforeAdmission(t *testing.T) {
	ctx := t.Context()
	side := newQueueSide(t)
	nas := t.TempDir()
	m := NewMirror(side.store, nas, contract.SystemClock{}, nil)
	job := checkpointMirrorJob(t, side.store, "job", "first")
	view := contract.View{Jobs: []contract.Job{job}}
	if err := m.Pass(ctx, view); err != nil {
		t.Fatal(err)
	}
	dir := filepath.Join(nas, "mycelium-checkpoint-mirror", job.ID)
	marker := filepath.Join(dir, "checkpoint.json")
	prior, err := os.ReadFile(marker)
	if err != nil {
		t.Fatal(err)
	}
	partial := filepath.Join(dir, "generation-2")
	writeFile(t, filepath.Join(partial, "state.bin"), []byte("abandoned"))
	// Restart with only the marker on disk to identify the published copy.
	m = NewMirror(side.store, nas, contract.SystemClock{}, nil)
	m.floor = 1024
	m.disk = func(*os.Root) (uint64, uint64, error) {
		if _, err := os.Stat(partial); err == nil {
			return 512, 4096, nil
		} else if !os.IsNotExist(err) {
			t.Fatal(err)
		}
		if got, err := os.ReadFile(marker); err != nil || !bytes.Equal(got, prior) {
			t.Fatalf("published marker before admission = %q, %v", got, err)
		}
		if _, err := os.Stat(filepath.Join(dir, "generation-1", "state.bin")); err != nil {
			t.Fatalf("published generation lost before admission: %v", err)
		}
		return 4096, 4096, nil
	}
	next := checkpointMirrorJob(t, side.store, job.ID, "third")
	next.ResumeFiles = &contract.FileCheckpoint{Generation: 3,
		Files: contract.FileManifest{"generation-3/state.bin": next.ResumeFiles.Files["generation-1/state.bin"]}}
	// A different checkpoint would stop this pass at the floor if cleanup
	// waited until we reached the superseding job.
	first := checkpointMirrorJob(t, side.store, "first-in-pass", "other")
	if err := m.Pass(ctx, contract.View{Jobs: []contract.Job{first, next}}); err != nil {
		t.Fatal(err)
	}
	if data, err := os.ReadFile(filepath.Join(dir, "generation-3", "state.bin")); err != nil || string(data) != "third" {
		t.Fatalf("successor contents = %q, %v", data, err)
	}
	if _, err := os.Stat(filepath.Join(dir, "generation-1")); !os.IsNotExist(err) {
		t.Fatalf("old published generation exists after successor: %v", err)
	}
}

func TestMirrorCopiesSmallerCheckpointAfterOversizedOne(t *testing.T) {
	side := newQueueSide(t)
	nas := t.TempDir()
	m := NewMirror(side.store, nas, contract.SystemClock{}, nil)
	m.floor = 1024
	m.disk = func(*os.Root) (uint64, uint64, error) { return 2048, 4096, nil }
	big := checkpointMirrorJob(t, side.store, "big", string(bytes.Repeat([]byte{'b'}, 2048)))
	bigger := checkpointMirrorJob(t, side.store, "bigger", strings.Repeat("c", 3000))
	small := checkpointMirrorJob(t, side.store, "small", "fits")
	if err := m.Pass(t.Context(), contract.View{Jobs: []contract.Job{big, bigger, small}}); !errors.Is(err, ErrNoRoom) {
		t.Fatalf("pass = %v, want oversized checkpoint to wait", err)
	}
	if _, err := os.Stat(filepath.Join(nas, "mycelium-checkpoint-mirror", big.ID, "checkpoint.json")); !os.IsNotExist(err) {
		t.Fatalf("oversized checkpoint marker = %v", err)
	}
	if _, err := os.Stat(filepath.Join(nas, "mycelium-checkpoint-mirror", small.ID, "checkpoint.json")); err != nil {
		t.Fatalf("checkpoint that fits was blocked: %v", err)
	}
	alerts := m.Alerts(m.clock.Now())
	if len(alerts) != 1 || alerts[0].VolumeFloor == nil || len(alerts[0].VolumeFloor.HeldJobs) != 2 {
		t.Fatalf("wanted both held jobs in one floor alert, got %+v", alerts)
	}
	for i, job := range []contract.Job{big, bigger} {
		marker, err := json.Marshal(job.ResumeFiles)
		if err != nil {
			t.Fatal(err)
		}
		file := job.ResumeFiles.Files["generation-1/state.bin"]
		want := contract.CheckpointMirrorHold{Job: job.ID, RequiredBytes: uint64(file.SizeBytes) + uint64(len(marker))}
		if got := alerts[0].VolumeFloor.HeldJobs[i]; got != want {
			t.Errorf("held job = %+v, want %+v", got, want)
		}
		if text := fmt.Sprintf("Job %s needs %d bytes.", want.Job, want.RequiredBytes); !strings.Contains(alerts[0].Text, text) {
			t.Errorf("alert %q omits %q", alerts[0].Text, text)
		}
	}

}

func TestMirrorReservesDestinationAllocationUnits(t *testing.T) {
	side := newQueueSide(t)
	nas := t.TempDir()
	m := NewMirror(side.store, nas, contract.SystemClock{}, nil)
	const block = 4096
	m.floor = 1024
	m.allocation = func(*os.Root) (uint64, error) { return block, nil }
	free := m.floor + block
	m.disk = func(*os.Root) (uint64, uint64, error) { return free, 10 * block, nil }
	job := checkpointMirrorJob(t, side.store, "small", "x")
	view := contract.View{Jobs: []contract.Job{job}}
	if err := m.Pass(t.Context(), view); !errors.Is(err, ErrNoRoom) {
		t.Fatalf("one allocation block admitted a marker and payload: %v", err)
	}
	marker := filepath.Join(nas, "mycelium-checkpoint-mirror", job.ID, "checkpoint.json")
	if _, err := os.Stat(marker); !os.IsNotExist(err) {
		t.Fatalf("unadmitted marker: %v", err)
	}
	alert := m.Alerts(m.clock.Now())[0].VolumeFloor
	if alert.RequiredBytes != 2*block {
		t.Fatalf("required allocation = %d, want %d", alert.RequiredBytes, 2*block)
	}
	free += block
	if err := m.Pass(t.Context(), view); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(marker); err != nil {
		t.Fatal(err)
	}
}

func TestMirrorRefusesConcurrentDestinationOwner(t *testing.T) {
	side := newQueueSide(t)
	nas := t.TempDir()
	other := NewMirror(side.store, nas, contract.SystemClock{}, nil)
	job := checkpointMirrorJob(t, side.store, "job", "payload")
	expired := job
	expired.State, expired.FilesExpired = contract.StateSucceeded, true
	opener := mirrorBlobOpener{Blobs: side.store, open: func(ctx context.Context, ref contract.FileRef) (io.ReadCloser, error) {
		if err := other.Pass(ctx, contract.View{Jobs: []contract.Job{expired}}); !localfs.LockBusy(err) {
			t.Fatalf("competing destination owner was not refused: %v", err)
		}
		return side.store.Open(ctx, ref)
	}}
	first := NewMirror(opener, nas, contract.SystemClock{}, nil)
	view := contract.View{Jobs: []contract.Job{job}}
	if err := first.Pass(t.Context(), view); err != nil {
		t.Fatal(err)
	}
	if err := other.Pass(t.Context(), view); err != nil {
		t.Fatalf("another owner could not recover after the pass: %v", err)
	}
	data, err := os.ReadFile(filepath.Join(nas, "mycelium-checkpoint-mirror", job.ID, "generation-1", "state.bin"))
	if err != nil || string(data) != "payload" {
		t.Fatalf("published data = %q, %v", data, err)
	}
}

func TestMirrorPrunesLegacyMarkerTempsWithoutDeletingPublishedPayload(t *testing.T) {
	side := newQueueSide(t)
	nas := t.TempDir()
	job := checkpointMirrorJob(t, side.store, "job", "payload")
	const payload = ".myce-0123456789abcdef.tmp"
	job.ResumeFiles.Files = contract.FileManifest{payload: job.ResumeFiles.Files["generation-1/state.bin"]}
	dir := filepath.Join(nas, "mycelium-checkpoint-mirror", job.ID)
	marker, err := json.Marshal(job.ResumeFiles)
	if err != nil {
		t.Fatal(err)
	}
	writeFile(t, filepath.Join(dir, "checkpoint.json"), marker)
	writeFile(t, filepath.Join(dir, payload), []byte("payload"))
	temp := filepath.Join(dir, ".myce-fedcba9876543210.tmp")
	writeFile(t, temp, []byte("abandoned marker"))
	m := NewMirror(side.store, nas, contract.SystemClock{}, nil)
	if err := m.Pass(t.Context(), contract.View{Jobs: []contract.Job{job}}); err != nil {
		t.Fatal(err)
	}
	if data, err := os.ReadFile(filepath.Join(dir, payload)); err != nil || string(data) != "payload" {
		t.Fatalf("published file = %q, %v", data, err)
	}
	if _, err := os.Stat(temp); !os.IsNotExist(err) {
		t.Fatalf("abandoned marker remained: %v", err)
	}
}

func TestMirrorBoundsFloorAlert(t *testing.T) {
	side := newQueueSide(t)
	m := NewMirror(side.store, t.TempDir(), contract.SystemClock{}, nil)
	m.floor = 1024
	m.disk = func(*os.Root) (uint64, uint64, error) { return 1025, 4096, nil }
	job := checkpointMirrorJob(t, side.store, "held", "xx")
	var view contract.View
	for i := range 1000 {
		job.ID = fmt.Sprintf("job-%04d", i)
		view.Jobs = append(view.Jobs, job)
	}
	if err := m.Pass(t.Context(), view); !errors.Is(err, ErrNoRoom) {
		t.Fatal(err)
	}
	marker, err := json.Marshal(job.ResumeFiles)
	if err != nil {
		t.Fatal(err)
	}
	alerts := m.Alerts(m.clock.Now())
	if len(alerts) != 1 || alerts[0].VolumeFloor == nil {
		t.Fatalf("floor alerts = %+v", alerts)
	}
	a := alerts[0]
	if a.VolumeFloor.HeldCount != 1000 || a.VolumeFloor.RequiredBytes != 1000*uint64(len(marker)+2) ||
		len(a.VolumeFloor.HeldJobs) != 3 || a.VolumeFloor.HeldJobs[0].Job != "job-0000" || len(a.Text) > 512 {
		t.Fatalf("floor summary = %+v, %q", a.VolumeFloor, a.Text)
	}
}

func TestMirrorDoesNotStrandSpaceWithAnIncompleteGeneration(t *testing.T) {
	for _, tc := range []struct {
		name        string
		interrupted bool
	}{
		{"new", false},
		{"interrupted", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			side := newQueueSide(t)
			nas := t.TempDir()
			m := NewMirror(side.store, nas, contract.SystemClock{}, nil)
			m.floor = 1024
			const headroom = 1024
			big := checkpointMirrorJob(t, side.store, "big", strings.Repeat("a", 900))
			sibling := checkpointMirrorJob(t, side.store, "sibling", strings.Repeat("b", 1200))
			big.ResumeFiles.Files["generation-1/sibling"] = sibling.ResumeFiles.Files["generation-1/state.bin"]
			small := checkpointMirrorJob(t, side.store, "small", strings.Repeat("c", 200))

			bigJobDir := filepath.Join(nas, "mycelium-checkpoint-mirror", big.ID)
			bigDir := filepath.Join(bigJobDir, "generation-1")
			stagedMarker := filepath.Join(bigJobDir, ".myce-1234567890abcdef.tmp")
			if tc.interrupted {
				writeFile(t, filepath.Join(bigDir, "state.bin"), bytes.Repeat([]byte("a"), 900))
				writeFile(t, stagedMarker, bytes.Repeat([]byte("x"), 100))
			}
			probes := 0
			m.disk = func(*os.Root) (uint64, uint64, error) {
				probes++
				free := m.floor + headroom
				err := filepath.WalkDir(nas, func(path string, entry os.DirEntry, err error) error {
					if err != nil || entry.IsDir() {
						return err
					}
					info, err := entry.Info()
					if err == nil {
						free -= uint64(info.Size())
					}
					return err
				})
				return free, m.floor + headroom, err
			}
			for pass := 1; pass <= 3; pass++ {
				probes = 0
				view := contract.View{Jobs: []contract.Job{big, small}}
				if err := m.Pass(t.Context(), view); !errors.Is(err, ErrNoRoom) {
					t.Fatalf("pass %d = %v, want the oversized generation held", pass, err)
				}
				smallMarker := filepath.Join(nas, "mycelium-checkpoint-mirror", small.ID, "checkpoint.json")
				if _, err := os.Stat(smallMarker); err != nil {
					t.Fatalf("pass %d blocked the smaller checkpoint: %v", pass, err)
				}
				for _, path := range []string{bigDir, stagedMarker} {
					if _, err := os.Stat(path); !os.IsNotExist(err) {
						t.Fatalf("pass %d left incomplete data at %s: %v", pass, path, err)
					}
				}
				wantProbes := 1
				if pass == 1 {
					wantProbes = 2
				}
				if probes != wantProbes {
					t.Fatalf("pass %d used %d probes, want %d", pass, probes, wantProbes)
				}
			}
		})
	}
}

type mirrorBlobOpener struct {
	contract.Blobs
	open func(context.Context, contract.FileRef) (io.ReadCloser, error)
}

func (b mirrorBlobOpener) Open(ctx context.Context, ref contract.FileRef) (io.ReadCloser, error) {
	return b.open(ctx, ref)
}

func TestMirrorReclaimsFailedGenerationBeforeTryingNextJob(t *testing.T) {
	side := newQueueSide(t)
	nas := t.TempDir()
	big := checkpointMirrorJob(t, side.store, "big", strings.Repeat("a", 900))
	sibling := checkpointMirrorJob(t, side.store, "sibling", strings.Repeat("b", 900))
	big.ResumeFiles = &contract.FileCheckpoint{Generation: 2, Files: contract.FileManifest{
		"generation-2/state.bin": big.ResumeFiles.Files["generation-1/state.bin"],
		"generation-2/sibling":   sibling.ResumeFiles.Files["generation-1/state.bin"],
	}}
	small := checkpointMirrorJob(t, side.store, "small", strings.Repeat("c", 1400))
	next := checkpointMirrorJob(t, side.store, "next", strings.Repeat("d", 1400))
	big.Queued = time.Unix(1, 0)
	next.Queued = time.Unix(2, 0)

	jobDir := filepath.Join(nas, "mycelium-checkpoint-mirror", big.ID)
	bigDir := filepath.Join(jobDir, "generation-2")
	const previous = "published checkpoint"
	previousFile := filepath.Join(jobDir, "generation-1", "state.bin")
	marker := filepath.Join(jobDir, "checkpoint.json")
	published, err := json.Marshal(contract.FileCheckpoint{Generation: 1,
		Files: contract.FileManifest{"generation-1/state.bin": refOf([]byte(previous))}})
	if err != nil {
		t.Fatal(err)
	}
	writeFile(t, previousFile, []byte(previous))
	writeFile(t, marker, published)
	sourceFailure := errors.New("injected checkpoint source failure")
	var opened []contract.FileRef
	bigOpens := 0
	opener := mirrorBlobOpener{Blobs: side.store, open: func(ctx context.Context, ref contract.FileRef) (io.ReadCloser, error) {
		opened = append(opened, ref)
		if ref.SizeBytes == 900 {
			bigOpens++
			if bigOpens == 2 {
				entries, err := os.ReadDir(bigDir)
				if err != nil || len(entries) != 1 {
					t.Fatalf("failure did not interrupt a partially copied generation: %v, %v", entries, err)
				}
				return nil, sourceFailure
			}
		}
		return side.store.Open(ctx, ref)
	}}
	m := NewMirror(opener, nas, contract.SystemClock{}, nil)
	m.floor = 1024
	const headroom = 2200
	m.disk = func(*os.Root) (uint64, uint64, error) {
		free := m.floor + headroom + uint64(len(published)+len(previous))
		err := filepath.WalkDir(nas, func(_ string, entry os.DirEntry, err error) error {
			if err != nil || entry.IsDir() {
				return err
			}
			info, err := entry.Info()
			if err == nil {
				free -= uint64(info.Size())
			}
			return err
		})
		return free, m.floor + headroom, err
	}

	if err := m.Pass(t.Context(), contract.View{Jobs: []contract.Job{big, small}}); !errors.Is(err, sourceFailure) {
		t.Fatalf("expected a source failure, got %v", err)
	}
	if _, err := os.Stat(filepath.Join(nas, "mycelium-checkpoint-mirror", small.ID, "checkpoint.json")); err != nil {
		t.Fatalf("failed generation blocked smaller checkpoint: %v", err)
	}
	if _, err := os.Stat(bigDir); !os.IsNotExist(err) {
		t.Fatalf("failed generation left partial copies: %v", err)
	}
	if got, err := os.ReadFile(marker); err != nil || !bytes.Equal(got, published) {
		t.Fatalf("failed copy replaced the published marker: %q, %v", got, err)
	}
	if got, err := os.ReadFile(previousFile); err != nil || string(got) != previous {
		t.Fatalf("failed copy replaced the published checkpoint: %q, %v", got, err)
	}

	opened = nil
	small.State, small.FilesExpired = contract.StateSucceeded, true
	if err := m.Pass(t.Context(), contract.View{Jobs: []contract.Job{next, big, small}}); !errors.Is(err, ErrNoRoom) {
		t.Fatalf("fresh job should wait for enough space after the retry: %v", err)
	}
	if len(opened) != 2 || opened[0].SizeBytes != 900 || opened[1].SizeBytes != 900 {
		t.Fatalf("new job took space from the recovered older job: %v", opened)
	}
	if _, err := os.Stat(filepath.Join(bigDir, "state.bin")); err != nil {
		t.Fatalf("recovered checkpoint was not published: %v", err)
	}
}

func TestMirrorReclaimsNewPartialDespiteCorruptMarker(t *testing.T) {
	side := newQueueSide(t)
	nas := t.TempDir()
	job := checkpointMirrorJob(t, side.store, "job", "first")
	second := checkpointMirrorJob(t, side.store, "second", "second")
	job.ResumeFiles = &contract.FileCheckpoint{Generation: 2, Files: contract.FileManifest{
		"generation-2/first":  job.ResumeFiles.Files["generation-1/state.bin"],
		"generation-2/second": second.ResumeFiles.Files["generation-1/state.bin"],
	}}
	dir := filepath.Join(nas, "mycelium-checkpoint-mirror", job.ID)
	old := filepath.Join(dir, "generation-1", "state.bin")
	writeFile(t, old, []byte("old copy"))
	marker := filepath.Join(dir, "checkpoint.json")
	writeFile(t, marker, []byte("corrupt"))
	sourceFailure := errors.New("checkpoint interrupted during copy")
	opens := 0
	opener := mirrorBlobOpener{Blobs: side.store, open: func(ctx context.Context, ref contract.FileRef) (io.ReadCloser, error) {
		opens++
		if opens == 2 {
			if files, err := os.ReadDir(filepath.Join(dir, "generation-2")); err != nil || len(files) != 1 {
				t.Fatalf("failure missed partial copy: %v, %v", files, err)
			}
			return nil, sourceFailure
		}
		return side.store.Open(ctx, ref)
	}}
	m := NewMirror(opener, nas, contract.SystemClock{}, nil)
	if err := m.Pass(t.Context(), contract.View{Jobs: []contract.Job{job}}); !errors.Is(err, sourceFailure) {
		t.Fatalf("partial pass returned %v", err)
	}
	for name := range job.ResumeFiles.Files {
		if _, err := os.Stat(filepath.Join(dir, filepath.FromSlash(name))); !os.IsNotExist(err) {
			t.Fatalf("partial copy retained %s: %v", name, err)
		}
	}
	if data, err := os.ReadFile(old); err != nil || string(data) != "old copy" {
		t.Fatalf("older unknown copy = %q, %v", data, err)
	}
	if data, err := os.ReadFile(marker); err != nil || string(data) != "corrupt" {
		t.Fatalf("corrupt marker after interrupted copy = %q, %v", data, err)
	}
}

func TestMirrorExpiryStillRunsDuringFloorHold(t *testing.T) {
	side := newQueueSide(t)
	nas := t.TempDir()
	m := NewMirror(side.store, nas, contract.SystemClock{}, nil)
	held := checkpointMirrorJob(t, side.store, "held", "state")
	expired := contract.Job{ID: "expired", State: contract.StateSucceeded, FilesExpired: true}
	expiredDir := filepath.Join(nas, "mycelium-checkpoint-mirror", expired.ID)
	writeFile(t, filepath.Join(expiredDir, "checkpoint.json"), []byte("old mirror marker"))
	m.floor = 1024
	m.disk = func(*os.Root) (uint64, uint64, error) { return 512, 4096, nil }
	if err := m.Pass(t.Context(), contract.View{Jobs: []contract.Job{held, expired}}); !errors.Is(err, ErrNoRoom) {
		t.Fatalf("pass = %v, want floor hold", err)
	}
	if _, err := os.Stat(expiredDir); !os.IsNotExist(err) {
		t.Fatalf("expired mirror left behind during a hold: %v", err)
	}
}

func TestMirrorRetriesOnlyUnverifiedFiles(t *testing.T) {
	ctx := t.Context()
	side := newQueueSide(t)
	nas := t.TempDir()
	clock := advancingCopyClock{contract.NewFakeClock(time.Now())}
	budget := NewNASCopyBudget(1<<20, clock)
	m := NewMirror(side.store, nas, clock, budget)
	m.floor = 1024
	m.disk = func(*os.Root) (uint64, uint64, error) { return 2048, 4096, nil }
	const readyName, missingName = "generation-1/ready", "generation-1/missing"
	ready := make([]byte, 128<<10)
	missing := []byte("unavailable checkpoint data")
	corrupt := bytes.Repeat([]byte{1}, len(missing))
	readyRef, missingRef := refOf(ready), refOf(missing)
	checkpoint := &contract.FileCheckpoint{Generation: 1, Files: contract.FileManifest{readyName: readyRef, missingName: missingRef}}
	view := contract.View{Jobs: []contract.Job{{ID: "job-1", State: contract.StateRunning, ResumeFiles: checkpoint}}}
	dir := filepath.Join(nas, "mycelium-checkpoint-mirror", "job-1")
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
func (q viewQueue) Events(ctx context.Context, _ uint64) (contract.EventStream, error) {
	events := make(chan contract.Event)
	context.AfterFunc(ctx, func() { close(events) })
	return contract.EventStream{Events: events}, nil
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
	mirrored := filepath.Join(nas, "mycelium-checkpoint-mirror", "job-1", "checkpoint.json")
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

func TestMirrorWaitsForSubscriptionRelease(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		q := &refusingQueue{events: make(chan contract.Event)}
		m := NewMirror(nil, t.TempDir(), contract.SystemClock{}, nil)
		done := make(chan error, 1)
		go func() { done <- m.Run(ctx, q) }()
		synctest.Wait()
		cancel()
		synctest.Wait()
		select {
		case <-done:
			t.Fatal("mirror returned with an event reader still holding the store")
		default:
		}
		close(q.events)
		if err := <-done; err != nil {
			t.Fatal(err)
		}
	})
}

func TestMirrorFloorIgnoresJobEventsUntilRetry(t *testing.T) {
	ctx := t.Context()
	clock := contract.NewFakeClock(time.Now())
	m := NewMirror(nil, t.TempDir(), clock, nil)
	m.floor = 1024
	probes := 0
	m.disk = func(*os.Root) (uint64, uint64, error) {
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

type mirrorRetryClock struct {
	*contract.FakeClock
	armed chan time.Duration
}

func (c mirrorRetryClock) After(delay time.Duration) <-chan time.Time {
	timer := c.FakeClock.After(delay)
	c.armed <- delay
	return timer
}

func TestMirrorRetriesFloorHoldWhenSpaceReturns(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	side := newQueueSide(t)
	nas := t.TempDir()
	clock := mirrorRetryClock{FakeClock: contract.NewFakeClock(time.Now()), armed: make(chan time.Duration, 2)}
	m := NewMirror(side.store, nas, clock, nil)
	m.floor = 1024
	generationProbe := make(chan struct{})
	probes := 0
	m.disk = func(*os.Root) (uint64, uint64, error) {
		probes++
		switch probes {
		case 1:
			return 512, 4096, nil
		case 2:
			close(generationProbe)
		}
		return 4096, 4096, nil
	}
	job := checkpointMirrorJob(t, side.store, "job", "state")
	view := contract.View{Jobs: []contract.Job{job}}
	done := make(chan error, 1)
	go func() { done <- m.Run(ctx, viewQueue{v: view}) }()

	select {
	case delay := <-clock.armed:
		if delay != mirrorRetry {
			t.Fatalf("retry delay = %v", delay)
		}
	case <-ctx.Done():
		t.Fatal("retry timer was not armed")
	}
	if alerts := m.Alerts(clock.Now()); len(alerts) != 1 || alerts[0].Code != contract.AlertCheckpointMirrorHeldByFloor {
		t.Fatalf("before timer: %+v", alerts)
	}
	clock.Advance(mirrorRetry)
	select {
	case <-generationProbe:
	case <-ctx.Done():
		t.Fatal("mirror did not retry after space returned without a job event")
	}
	m.pass.Lock()
	m.pass.Unlock()
	if alerts := m.Alerts(clock.Now()); len(alerts) != 0 {
		t.Fatalf("after recovered pass: %+v", alerts)
	}
	if _, err := os.Stat(filepath.Join(nas, "mycelium-checkpoint-mirror", job.ID, "checkpoint.json")); err != nil {
		t.Fatalf("marker was not published on timer recovery: %v", err)
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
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
	context.AfterFunc(ctx, func() { close(q.events) })
	q.refuses.Store(2)
	ran := make(chan error, 1)
	go func() { ran <- m.Run(ctx, q) }()
	mirrored := filepath.Join(nas, "mycelium-checkpoint-mirror", "job-1", "checkpoint.json")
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

func (q *endedMirrorQueue) Events(ctx context.Context, seq uint64) (contract.EventStream, error) {
	if q.subscribed.Swap(true) {
		return q.viewQueue.Events(ctx, seq)
	}
	events := make(chan contract.Event)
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
		_, err := os.Stat(filepath.Join(nas, "mycelium-checkpoint-mirror", job.ID, "checkpoint.json"))
		return err == nil && len(m.Alerts(clock.Now())) == 0
	})
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}
