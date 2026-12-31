package files

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"

	"mycelium/v7/contract"
	jobstore "mycelium/v7/store"
)

const helperSaves = `
import importlib.util, json, os, sys, time
spec = importlib.util.spec_from_file_location("checkpoint", sys.argv[1])
cp = importlib.util.module_from_spec(spec)
spec.loader.exec_module(cp)
c = cp.Checkpoint()
d = c.directory
gens = lambda: sorted(p.name for p in d.iterdir() if p.is_dir() and p.name.startswith("generation-"))
assert c.load_files() is None
for i in range(1, 7):
    with c.save_files(expected_bytes=64) as folder:
        (folder / "state.json").write_text(json.dumps({"step": i}))
        (folder / "sub").mkdir()
        (folder / "sub" / "w.bin").write_bytes(os.urandom(32))
    assert len(gens()) <= 3, gens()
    if i % 2:
        continue
    deadline = time.time() + 30
    while True:
        try:
            if json.loads((d / ".myce-accepted.json").read_text())["generation"] == i:
                break
        except FileNotFoundError:
            pass
        if time.time() > deadline:
            sys.exit("generation %d was never accepted" % i)
        time.sleep(0.02)
print(json.dumps(gens()))
`

const helperLoads = `
import importlib.util, json, sys
spec = importlib.util.spec_from_file_location("checkpoint", sys.argv[1])
cp = importlib.util.module_from_spec(spec)
spec.loader.exec_module(cp)
c = cp.Checkpoint()
folder = c.load_files()
c.due()
print(json.dumps({"folder": folder.name, "state": json.loads((folder / "state.json").read_text())}))
`

func python(t *testing.T, script, dir string) string {
	t.Helper()
	py, err := exec.LookPath("python3")
	if err != nil {
		t.Skip("python3 is not installed")
	}
	helper, _ := filepath.Abs("../../clients/python/src/mycelium/checkpoint.py")
	cmd := exec.Command(py, "-I", "-c", script, helper)
	cmd.Env = []string{"PATH=" + os.Getenv("PATH"), "HOME=" + os.Getenv("HOME"),
		contract.EnvCheckpointDir + "=" + dir, contract.EnvCheckpointProt + "=" + contract.CheckpointProtocolFiles,
		contract.EnvInterruption + "=60"}
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("helper: %v\n%s", err, out)
	}
	return strings.TrimSpace(string(out))
}

func TestPublisherWithThePythonHelper(t *testing.T) {
	q := newQueueSide(t)
	ref := contract.AttemptRef{Job: "job-1", Attempt: 3}
	api := &fakeWorkerAPI{b: q.store, current: ref}
	dir := t.TempDir()
	pub := NewPublisher(q.t, api, "machine-a", "session-1", dir, ref).(*publisher)
	pub.poll = 10 * time.Millisecond
	if err := pub.Restore(context.Background(), contract.Launch{Resumable: true}); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	ran := make(chan error, 1)
	go func() { ran <- pub.Run(ctx) }()

	kept := python(t, helperSaves, dir)
	var gens []string
	json.Unmarshal([]byte(kept), &gens)
	if len(gens) > 3 || api.generation() != 6 {
		t.Fatalf("helper kept %v; queue accepted %d", gens, api.generation())
	}
	cancel()
	if err := <-ran; err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{contract.CheckpointSending, contract.CheckpointAccepted} {
		info, err := os.Stat(filepath.Join(dir, name))
		if err != nil {
			t.Fatal(err)
		}
		if mode := info.Mode().Perm(); runtime.GOOS != "windows" && mode != 0644 {
			t.Fatalf("job cannot read worker status %s with mode %04o", name, mode)
		}
	}

	// A writer without the helper saves once more on SIGTERM; the worker
	// publishes it after the process exited.
	writeFile(t, dir+"/generation-7/state.json", []byte(`{"step": 7}`))
	m := map[string]any{"protocol": contract.CheckpointProtocolFiles, "myce_checkpoint": map[string]any{
		"generation": 7, "save_seconds": 0.5, "files": map[string]contract.FileRef{"generation-7/state.json": refOf([]byte(`{"step": 7}`))}}}
	data, _ := json.Marshal(m)
	writeFile(t, dir+"/generation.json", data)
	if err := pub.Final(context.Background()); err != nil {
		t.Fatal(err)
	}
	var ack acceptedRecord
	raw, _ := os.ReadFile(dir + "/" + contract.CheckpointAccepted)
	if json.Unmarshal(raw, &ack) != nil || ack.Generation != 7 || ack.Marker != refOf(data) || api.generation() != 7 {
		t.Fatalf("acknowledgement %s, queue at %d", raw, api.generation())
	}
	if _, err := os.Stat(dir + "/generation-6"); !os.IsNotExist(err) {
		t.Fatal("an accepted-over generation stayed")
	}
	// After exit no helper retires anything: the final save writes no
	// sending record on a disk the save may have filled.
	if sending, _ := os.ReadFile(dir + "/" + contract.CheckpointSending); string(sending) == string(data) {
		t.Fatal("the final save wrote a sending record")
	}

	// The next attempt, anywhere, resumes from the accepted generation.
	next := t.TempDir()
	resume := api.accepted
	restorer := NewPublisher(q.t, api, "machine-b", "session-2", next, contract.AttemptRef{Job: "job-1", Attempt: 4})
	if err := restorer.Restore(context.Background(), contract.Launch{Resumable: true, Resume: &resume, SaveTime: 2 * time.Second}); err != nil {
		t.Fatal(err)
	}
	if got := python(t, helperLoads, next); got != `{"folder": "generation-7", "state": {"step": 7}}` {
		t.Fatalf("helper loaded %s", got)
	}

	// A save the queue no longer has pauses the job for its owner.
	gone := contract.FileCheckpoint{Generation: 9, Files: contract.FileManifest{"generation-9/x": refOf([]byte("lost"))}}
	err := NewPublisher(q.t, api, "m", "s", t.TempDir(), ref).Restore(context.Background(), contract.Launch{Resumable: true, Resume: &gone})
	if causeCode(t, err).Code != "checkpoint_floor_missing" {
		t.Fatalf("missing save: %v", err)
	}
}

func TestPublisherStopsOnAStaleAttempt(t *testing.T) {
	q := newQueueSide(t)
	dir := t.TempDir()
	writeFile(t, dir+"/generation-1/a", []byte("a"))
	data, _ := json.Marshal(map[string]any{"protocol": contract.CheckpointProtocolFiles, "myce_checkpoint": map[string]any{
		"generation": 1, "files": map[string]contract.FileRef{"generation-1/a": refOf([]byte("a")), "generation-1/b.tmp": refOf(nil)}}})
	writeFile(t, dir+"/generation.json", data)
	api := &fakeWorkerAPI{b: q.store, current: contract.AttemptRef{Job: "j", Attempt: 2}}
	pub := NewPublisher(q.t, api, "m", "s", dir, contract.AttemptRef{Job: "j", Attempt: 1}).(*publisher)
	pub.poll = time.Millisecond
	err := pub.Run(context.Background())
	if !errors.Is(err, contract.ErrStale) {
		t.Fatalf("stale attempt: %v", err)
	}
	if _, err := os.Stat(dir + "/generation-1/a"); err != nil {
		t.Fatal("a refused generation was deleted")
	}
}

func TestPublisherRejectsAGenerationWithOnlyTemporaryFiles(t *testing.T) {
	q := newQueueSide(t)
	dir := t.TempDir()
	ref := contract.AttemptRef{Job: "j", Attempt: 1}
	api := &fakeWorkerAPI{b: q.store, current: ref}
	pub := NewPublisher(q.t, api, "m", "s", dir, ref)
	save := func(gen int, name string) {
		path := fmt.Sprintf("generation-%d/%s", gen, name)
		data := []byte("checkpoint")
		writeFile(t, filepath.Join(dir, path), data)
		var m marker
		m.Protocol = contract.CheckpointProtocolFiles
		m.Body.Generation = int64(gen)
		m.Body.Files = map[string]contract.FileRef{path: refOf(data)}
		raw, err := json.Marshal(m)
		if err != nil {
			t.Fatal(err)
		}
		writeFile(t, filepath.Join(dir, contract.CheckpointMarker), raw)
	}
	save(1, "state")
	if err := pub.Final(t.Context()); err != nil {
		t.Fatal(err)
	}
	save(2, "state.tmp")
	err := pub.Final(t.Context())
	if gen := api.generation(); !errors.Is(err, contract.ErrCheckpointInvalid) || gen != 1 {
		t.Fatalf("temporary-only checkpoint: final error = %v, accepted generation = %d, want invalid and generation 1", err, gen)
	}
	if _, err := os.Stat(filepath.Join(dir, "generation-1", "state")); err != nil {
		t.Fatalf("last usable checkpoint was removed: %v", err)
	}
}

func TestPublisherRetriesMissingCheckpointFileWhileRunning(t *testing.T) {
	q := newQueueSide(t)
	dir := t.TempDir()
	ref := contract.AttemptRef{Job: "j", Attempt: 1}
	api := &fakeWorkerAPI{b: q.store, current: ref}
	pub := NewPublisher(q.t, api, "m", "s", dir, ref).(*publisher)
	save := func(gen int64) (string, []byte) {
		t.Helper()
		name := contract.ProgramPart(gen, 0)
		data := fmt.Appendf(nil, "checkpoint %d", gen)
		var m marker
		m.Protocol = contract.CheckpointProtocolFiles
		m.Body.Generation = gen
		m.Body.Files = map[string]contract.FileRef{name: refOf(data)}
		raw, err := json.Marshal(m)
		if err != nil {
			t.Fatal(err)
		}
		writeFile(t, filepath.Join(dir, contract.CheckpointMarker), raw)
		return filepath.Join(dir, name), data
	}
	late, data := save(1)
	for range 3 {
		if err := pub.publish(t.Context(), false); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("checkpoint with a missing file: %v, want a retryable missing file", err)
		}
	}
	if api.sent != 1 {
		t.Fatalf("sent %d queue updates while the same file was missing, want one", api.sent)
	}
	writeFile(t, late, data)
	if err := pub.publish(t.Context(), false); err != nil || api.generation() != 1 {
		t.Fatalf("checkpoint did not recover without a new marker: generation %d, err %v", api.generation(), err)
	}
	save(2)
	if err := pub.publish(t.Context(), false); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("second checkpoint with a missing file: %v", err)
	}
	newer, data := save(3)
	writeFile(t, newer, data)
	if err := pub.publish(t.Context(), false); err != nil || api.generation() != 3 {
		t.Fatalf("newer checkpoint did not replace the incomplete one: generation %d, err %v", api.generation(), err)
	}
	save(4)
	if err := pub.publish(t.Context(), false); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("checkpoint with a missing file before exit: %v", err)
	}
	if err := pub.Final(t.Context()); !errors.Is(err, contract.ErrCheckpointInvalid) || api.generation() != 3 {
		t.Fatalf("after exit, got generation %d and %v, want to fall back to generation 3", api.generation(), err)
	}
}

func TestFinalCheckpointNoticeSaysWhichSaveWasKept(t *testing.T) {
	for _, tc := range []struct {
		name       string
		earlier    bool
		loseReply  bool
		tryAnother bool
		notice     string
	}{
		{"no earlier save", false, false, false,
			"Save 2 was not kept. The worker could not finish saving it after the job ended (0 of 1 files, 0 B of 4 B confirmed stored)."},
		{"earlier save was kept", true, false, false,
			"Save 2 was not kept. The worker could not finish saving it after the job ended (0 of 1 files, 0 B of 4 B confirmed stored). Save 1 was kept."},
		{"queue kept save but reply was lost", true, true, false,
			"The worker could not confirm whether save 2 was kept (1 of 1 files, 4 B of 4 B confirmed stored). Save 1 was the last save confirmed kept."},
		{"lost reply before mid-run replacement", true, true, true,
			"Save 3 was not kept. The worker could not finish saving it after the job ended (0 of 1 files, 0 B of 4 B confirmed stored). Save 1 was the last save confirmed kept."},
	} {
		t.Run(tc.name, func(t *testing.T) {
			q := newQueueSide(t)
			dir := t.TempDir()
			ref := contract.AttemptRef{Job: "j", Attempt: 1}
			queue := &fakeWorkerAPI{b: q.store, current: ref}
			var api contract.WorkerAPI = queue
			if tc.loseReply {
				api = checkpointReplyLost{fakeWorkerAPI: queue, generation: 2}
			}
			pub := NewPublisher(q.t, api, "m", "s", dir, ref).(*publisher)
			if err := pub.Restore(t.Context(), contract.Launch{Resumable: true}); err != nil {
				t.Fatal(err)
			}
			save := func(gen int64, payload string, writePayload bool) {
				t.Helper()
				name := fmt.Sprintf("generation-%d/state", gen)
				content := []byte(payload)
				var m marker
				m.Protocol = contract.CheckpointProtocolFiles
				m.Body.Generation = gen
				m.Body.Files = contract.FileManifest{name: refOf(content)}
				raw, err := json.Marshal(m)
				if err != nil {
					t.Fatal(err)
				}
				if writePayload {
					writeFile(t, filepath.Join(dir, name), content)
				}
				writeFile(t, filepath.Join(dir, contract.CheckpointMarker), raw)
			}
			if tc.earlier {
				save(1, "prev", true)
				if err := pub.publish(t.Context(), false); err != nil {
					t.Fatal(err)
				}
			}
			save(2, "last", tc.loseReply)
			wantErr := contract.ErrCheckpointInvalid
			switch {
			case tc.tryAnother:
				if err := pub.publish(t.Context(), false); !errors.Is(err, context.DeadlineExceeded) {
					t.Fatalf("lost reply: %v", err)
				}
				save(3, "next", false)
				if err := pub.publish(t.Context(), false); !errors.Is(err, os.ErrNotExist) {
					t.Fatalf("checkpoint with a missing file: %v", err)
				}
			case tc.loseReply:
				wantErr = context.DeadlineExceeded
			}
			if err := pub.Final(t.Context()); !errors.Is(err, wantErr) {
				t.Fatalf("final save returned %v, want %v", err, wantErr)
			}
			if tc.loseReply && queue.generation() != 2 {
				t.Fatal("the queue did not keep the save before losing the reply")
			}
			if got := pub.CheckpointNotices(); !slices.Equal(got, []string{tc.notice}) {
				t.Fatalf("notice = %q, want %q", got, tc.notice)
			}
		})
	}
}

func TestFinalCheckpointNoticeWithSaveFromAnotherForm(t *testing.T) {
	q := newQueueSide(t)
	dir := t.TempDir()
	ref := contract.AttemptRef{Job: "j", Attempt: 2}
	job := jobstore.Job{FormSaves: map[string]jobstore.FormSave{
		"darwin/arm64/metal/gpu-from-cuda": {Checkpoint: jobstore.Checkpoint{
			Generation: 7, Files: contract.FileManifest{"generation-7/state": q.storeBytes(t, []byte("old form"))},
		}},
	}}
	if job.SaveFor("linux/amd64/cuda") != nil || job.NewestSave().Generation != 7 {
		t.Fatal("expected a retained save unavailable to the as-written attempt")
	}
	api := &fakeWorkerAPI{b: q.store, current: ref}
	pub := NewPublisher(q.t, api, "m", "s", dir, ref).(*publisher)
	if err := pub.Restore(t.Context(), contract.Launch{Resumable: true}); err != nil {
		t.Fatal(err)
	}
	data, _ := restoreMarker(contract.Launch{Resume: &contract.FileCheckpoint{
		Generation: 1, Files: contract.FileManifest{"generation-1/state": refOf([]byte("last"))},
	}})
	writeFile(t, filepath.Join(dir, contract.CheckpointMarker), data)
	if err := pub.Final(t.Context()); !errors.Is(err, contract.ErrCheckpointInvalid) {
		t.Fatalf("final publication: %v", err)
	}
	want := "Save 1 was not kept. The worker could not finish saving it after the job ended (0 of 1 files, 0 B of 4 B confirmed stored)."
	if got := pub.CheckpointNotices(); !slices.Equal(got, []string{want}) {
		t.Fatalf("notices = %q, want %q", got, want)
	}
	t.Log(want)
}

func TestNewerSaveAfterALostCheckpointReplyStaysQuiet(t *testing.T) {
	q := newQueueSide(t)
	dir := t.TempDir()
	ref := contract.AttemptRef{Job: "j", Attempt: 1}
	queue := &fakeWorkerAPI{b: q.store, current: ref}
	api := checkpointReplyLost{fakeWorkerAPI: queue, generation: 1}
	p := NewPublisher(q.t, api, "m", "s", dir, ref).(*publisher)
	if err := p.Restore(t.Context(), contract.Launch{Resumable: true}); err != nil {
		t.Fatal(err)
	}
	save := func(gen int64, payload string) {
		t.Helper()
		content := []byte(payload)
		name := fmt.Sprintf("generation-%d/state", gen)
		data, _ := restoreMarker(contract.Launch{Resume: &contract.FileCheckpoint{
			Generation: gen, Files: contract.FileManifest{name: refOf(content)},
		}})
		writeFile(t, filepath.Join(dir, name), content)
		writeFile(t, filepath.Join(dir, contract.CheckpointMarker), data)
	}
	save(1, "prev")
	if err := p.publish(t.Context(), false); !errors.Is(err, context.DeadlineExceeded) || queue.generation() != 1 {
		t.Fatalf("first publication: %v, generation %d", err, queue.generation())
	}
	save(2, "last")
	if err := p.Final(t.Context()); err != nil || queue.generation() != 2 {
		t.Fatalf("final publication: %v, generation %d", err, queue.generation())
	}
	if got := p.CheckpointNotices(); len(got) != 0 {
		t.Fatalf("newer save was kept, got notices %q", got)
	}
}

type checkpointReplyLost struct {
	*fakeWorkerAPI
	generation int64
}

func (a checkpointReplyLost) PublishCheckpoint(ctx context.Context, p contract.CheckpointPublication) (contract.CheckpointAck, error) {
	ack, err := a.fakeWorkerAPI.PublishCheckpoint(ctx, p)
	if err == nil && ack.Accepted && ack.Generation == a.generation {
		return contract.CheckpointAck{}, context.DeadlineExceeded
	}
	return ack, err
}

// A poll whose save the queue accepted, on a disk too full for the record,
// never sends that save again: not on the next poll, not after exit. Older
// generations stay until a later poll has room to write the record.
func TestPublisherSendsAnAcceptedSaveOnceOnAFullDisk(t *testing.T) {
	q := newQueueSide(t)
	dir := t.TempDir()
	ref := contract.AttemptRef{Job: "j", Attempt: 1}
	api := &fakeWorkerAPI{b: q.store, current: ref}
	pub := NewPublisher(q.t, api, "m", "s", dir, ref).(*publisher)
	writeFile(t, dir+"/generation-1/a", []byte("old"))
	writeFile(t, dir+"/generation-2/a", []byte("new"))
	data, _ := json.Marshal(map[string]any{"protocol": contract.CheckpointProtocolFiles, "myce_checkpoint": map[string]any{
		"generation": 2, "files": map[string]contract.FileRef{"generation-2/a": refOf([]byte("new"))}}})
	writeFile(t, dir+"/generation.json", data)
	// A folder in the record's place refuses its write.
	record := filepath.Join(dir, contract.CheckpointAccepted)
	writeFile(t, record+"/x", nil)

	for range 2 {
		if err := pub.publish(t.Context(), false); err != nil {
			t.Errorf("poll: %v", err)
		}
	}
	if err := pub.Final(t.Context()); err != nil {
		t.Fatal(err)
	}
	if api.sent != 1 || api.generation() != 2 {
		t.Fatalf("sent %d times, queue at generation %d", api.sent, api.generation())
	}
	if _, err := os.Stat(dir + "/generation-1/a"); err != nil {
		t.Fatalf("an older generation was retired before the record was written: %v", err)
	}

	if err := os.RemoveAll(record); err != nil {
		t.Fatal(err)
	}
	if err := pub.publish(t.Context(), false); err != nil {
		t.Fatal(err)
	}
	var ack acceptedRecord
	raw, _ := os.ReadFile(record)
	if json.Unmarshal(raw, &ack) != nil || ack.Generation != 2 || ack.Marker != refOf(data) || api.sent != 1 {
		t.Fatalf("record %s after %d publications", raw, api.sent)
	}
	if _, err := os.Stat(dir + "/generation-1"); !os.IsNotExist(err) {
		t.Fatal("the superseded generation stayed after the record was written")
	}
}

// A save the queue has no more, or a queue that lost a file of the save before:
// the next try sends every file again.
func TestPublisherSendsAgainWhatTheQueueLost(t *testing.T) {
	q := newQueueSide(t)
	dir := t.TempDir()
	ref := contract.AttemptRef{Job: "j", Attempt: 1}
	api := &fakeWorkerAPI{b: q.store, current: ref}
	pub := NewPublisher(q.t, api, "m", "s", dir, ref).(*publisher)
	same := refOf([]byte("same"))
	save := func(gen int) {
		name := fmt.Sprintf("generation-%d/a", gen)
		writeFile(t, dir+"/"+name, []byte("same"))
		data, _ := json.Marshal(map[string]any{"protocol": contract.CheckpointProtocolFiles, "myce_checkpoint": map[string]any{
			"generation": gen, "files": map[string]contract.FileRef{name: same}}})
		writeFile(t, dir+"/generation.json", data)
	}
	save(1)
	if err := pub.publish(t.Context(), false); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(q.store.blobPath(same.SHA256)); err != nil {
		t.Fatal(err)
	}
	save(2)
	if err := pub.publish(t.Context(), false); err == nil {
		t.Fatal("the queue took a save it lost a file of")
	}
	if err := pub.publish(t.Context(), false); err != nil || api.generation() != 2 {
		t.Fatalf("queue at generation %d: %v", api.generation(), err)
	}
}

// A job is given room for one copy of its save, so that is all a restore takes.
func TestARestoreNeedsRoomForOneCopy(t *testing.T) {
	q := newQueueSide(t)
	save := bytes.Repeat([]byte("s"), 8<<20)
	ref := refOf(save)
	q.storeBytes(t, save)
	cache := t.TempDir()
	s := NewStager(cache, "", q.t, NewSweeper(12<<20))
	l := contract.Launch{Resumable: true, Resume: &contract.FileCheckpoint{Generation: 1, Files: contract.FileManifest{"generation-1/a": ref}}}
	var from contract.Transfer = q.t
	restore := func() {
		t.Helper()
		dir := filepath.Join(cache, "attempts", rand.Text())
		if err := os.MkdirAll(dir, 0o700); err != nil {
			t.Fatal(err)
		}
		budget, err := RestoreDiskBytes(dir, l)
		if err != nil {
			t.Fatal(err)
		}
		hold, err := s.sweep.Need(t.Context(), dir, budget)
		if err != nil {
			t.Fatal(err)
		}
		defer hold.Release()
		if err := NewPublisher(cachedTransfer{from, s}, nil, "m", "s", dir, contract.AttemptRef{Job: "j", Attempt: 2}).Restore(t.Context(), l); err != nil {
			t.Fatal(err)
		}
		if got, _ := os.ReadFile(dir + "/generation-1/a"); !bytes.Equal(got, save) {
			t.Fatal("the save came back different")
		}
		_ = os.RemoveAll(dir)
	}
	restore()
	if _, err := os.Stat(filepath.Join(cache, contract.FileKey(ref))); !os.IsNotExist(err) {
		t.Fatalf("a second copy was kept: %v", err)
	}
	writeFile(t, filepath.Join(cache, contract.FileKey(ref)), save) // fetched ahead
	from = offlineTransfer{}
	restore()
}

func TestFinalCheckpointResumesFromWorkerCache(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("checkpoint moves require a confined Unix rename")
	}
	q := newQueueSide(t)
	attempt := contract.AttemptRef{Job: "j", Attempt: 1}
	api := &fakeWorkerAPI{b: q.store, current: attempt}
	dir := t.TempDir()
	name, data := "generation-1/state", []byte("training state")
	ref := refOf(data)
	source := filepath.Join(dir, name)
	writeFile(t, source, data)
	original, err := os.Stat(source)
	if err != nil {
		t.Fatal(err)
	}
	var m marker
	m.Protocol, m.Body.Generation = contract.CheckpointProtocolFiles, 1
	m.Body.Files = contract.FileManifest{name: ref}
	raw, err := json.Marshal(m)
	if err != nil {
		t.Fatal(err)
	}
	writeFile(t, filepath.Join(dir, contract.CheckpointMarker), raw)
	cache := NewStager(t.TempDir(), "", q.t, NewSweeper(32<<20))
	pub := NewPublisher(cache.WithCache(), api, "m", "s", dir, attempt)
	if err := pub.Final(t.Context()); err != nil {
		t.Fatal(err)
	}
	pub.(*publisher).Retain(t.Context())
	if len(cache.Entries()) != 1 {
		t.Fatal("accepted save is not registered with ordinary eviction")
	}
	if err := os.RemoveAll(dir); err != nil {
		t.Fatal(err)
	}
	next := t.TempDir()
	restore := NewPublisher(cachedTransfer{offlineTransfer{}, cache}, api, "m", "s", next, contract.AttemptRef{Job: "j", Attempt: 2})
	if err := restore.Restore(t.Context(), contract.Launch{Resume: &api.accepted}); err != nil {
		t.Fatalf("restore with the queue transfer unavailable: %v", err)
	}
	dest := filepath.Join(next, name)
	if got, err := os.ReadFile(dest); err != nil || !bytes.Equal(got, data) {
		t.Fatalf("restored data = %q, err = %v", got, err)
	}
	if current, err := os.Stat(dest); err != nil || !os.SameFile(original, current) {
		t.Fatalf("the restored save is not the original file: %v", err)
	}
}

func TestCheckpointCacheRespectsStorageLimit(t *testing.T) {
	dir := t.TempDir()
	name, data := "generation-1/state", []byte("training state")
	source := filepath.Join(dir, name)
	writeFile(t, source, data)
	sweep := NewSweeper(uint64(len(data) - 1))
	cache := NewStager(t.TempDir(), "", nil, sweep)
	cache.retainCheckpoint(t.Context(), dir, name, refOf(data), os.Geteuid())
	if len(cache.Entries()) != 0 {
		t.Fatal("the checkpoint exceeded the worker's storage limit")
	}
	if _, err := os.Stat(source); err != nil {
		t.Fatalf("checkpoint missing before attempt cleanup: %v", err)
	}
}

func TestCheckpointOwnedByAnotherUIDUsesQueue(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("Unix file ownership")
	}
	q := newQueueSide(t)
	dir := t.TempDir()
	name, data := "generation-1/state", []byte("training state")
	ref := q.storeBytes(t, data)
	source := filepath.Join(dir, name)
	writeFile(t, source, data)
	cache := NewStager(t.TempDir(), "", q.t, NewSweeper(32<<20))
	// Model a worker and pooled job UID without provisioning accounts.
	cache.retainCheckpoint(t.Context(), dir, name, ref, os.Geteuid()+1)
	if len(cache.Entries()) != 0 {
		t.Fatal("another UID's file entered the worker cache")
	}
	if _, err := os.Stat(source); err != nil {
		t.Fatalf("the uncached attempt lost its source: %v", err)
	}
	next := t.TempDir()
	restore := NewPublisher(cache.WithCache(), nil, "m", "s", next, contract.AttemptRef{Job: "j", Attempt: 2})
	launch := contract.Launch{Resume: &contract.FileCheckpoint{Generation: 1, Files: contract.FileManifest{name: ref}}}
	if err := restore.Restore(t.Context(), launch); err != nil {
		t.Fatal(err)
	}
	if got, err := os.ReadFile(filepath.Join(next, name)); err != nil || !bytes.Equal(got, data) {
		t.Fatalf("queue restore = %q, err = %v", got, err)
	}
}
