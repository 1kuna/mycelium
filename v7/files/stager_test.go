package files

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/rand"
	"crypto/sha1"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"mycelium/v7/contract"
	manifest "mycelium/v7/internal/launch"
	"mycelium/v7/localfs"
)

func tarGz(t *testing.T, files map[string]string) []byte {
	var buf bytes.Buffer
	z := gzip.NewWriter(&buf)
	tw := tar.NewWriter(z)
	tw.WriteHeader(&tar.Header{Name: "./data/", Typeflag: tar.TypeDir, Mode: 0o755})
	for name, body := range files {
		tw.WriteHeader(&tar.Header{Name: name, Typeflag: tar.TypeReg, Mode: 0o644, Size: int64(len(body))})
		tw.Write([]byte(body))
	}
	tw.WriteHeader(&tar.Header{Name: "data/latest", Typeflag: tar.TypeSymlink, Linkname: "a.txt"})
	tw.Close()
	z.Close()
	return buf.Bytes()
}

func readEnvFile(t *testing.T, env map[string]string, key, rel string) string {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(env[key], rel))
	if err != nil {
		t.Fatalf("%s/%s: %v", key, rel, err)
	}
	return string(data)
}

type observingSweep struct {
	contract.Sweeper
	afterAdmission func()
}

func (s observingSweep) Need(ctx context.Context, root string, bytes uint64) (contract.DiskReservation, error) {
	hold, err := s.Sweeper.Need(ctx, root, bytes)
	if err == nil {
		s.afterAdmission()
	}
	return hold, err
}

func TestStageStopsAfterCancellationAtCopyAdmission(t *testing.T) {
	cache, work := t.TempDir(), t.TempDir()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	sweep := NewSweeper(0).(*sweeper)
	sweep.disk = roomy
	stage := NewStager(cache, "", nil, observingSweep{sweep, cancel})
	data := []byte("cached input")
	ref := refOf(data)
	writeFile(t, filepath.Join(cache, contract.FileKey(ref)), data)

	_, err := stage.Stage(ctx, contract.Launch{Inputs: contract.FileManifest{"input.txt": ref}}, work)
	_, statErr := os.Stat(filepath.Join(work, "input.txt"))
	if !errors.Is(err, context.Canceled) || !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("canceled stage returned %v, destination stat %v", err, statErr)
	}
}

func TestStageReportsSlowestInputWaitingForCache(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cache, work := t.TempDir(), t.TempDir()
		stage := NewStager(cache, "", nil, nil)
		data := []byte("input already being staged")
		slow, fast := refOf(data), refOf([]byte("available"))
		writeFile(t, filepath.Join(cache, contract.FileKey(slow)), data)
		writeFile(t, filepath.Join(cache, contract.FileKey(fast)), []byte("available"))
		release, err := stage.enter(t.Context(), contract.FileKey(slow))
		if err != nil {
			t.Fatal(err)
		}
		go func() {
			time.Sleep(3 * time.Second)
			release()
		}()
		staged, err := stage.Stage(t.Context(), contract.Launch{Inputs: contract.FileManifest{"first": slow, "second": fast}}, work)
		if err != nil {
			t.Fatal(err)
		}
		if got := staged.SlowestInput; got.Bytes != uint64(slow.SizeBytes) || got.Wait != 3*time.Second || got.Total < got.Wait || got.Fetch >= got.Wait || staged.Bytes != 0 {
			t.Fatalf("staging timing = %+v, fetched bytes = %d", got, staged.Bytes)
		}
	})
}

func TestStageArchiveCountsDownloadedBytesOnce(t *testing.T) {
	cache, nas := t.TempDir(), t.TempDir()
	payload := make([]byte, 7*mib)
	rand.Read(payload[:4*mib])
	archive := tarGz(t, map[string]string{"data/a.txt": string(payload)})
	writeFile(t, filepath.Join(nas, "corpus.tar.gz"), archive)
	ref := refOf(archive)
	sweep := NewSweeper(0).(*sweeper)
	sampledAfterDownload := false
	sweep.disk = func(string) (uint64, uint64, error) {
		free := uint64(50e9 + 12*mib)
		archives, err := filepath.Glob(filepath.Join(cache, "tmp", "tree-*", "data.archive"))
		if err != nil {
			return 0, 0, err
		}
		for _, name := range archives {
			info, err := os.Stat(name)
			if err != nil {
				return 0, 0, err
			}
			free -= uint64(info.Size())
			sampledAfterDownload = true
		}
		return free, 1000 * gib, nil
	}
	id, err := localfs.Volume(cache)
	if err != nil {
		t.Fatal(err)
	}
	volumes := []contract.DiskVolume{{ID: id, Roots: []string{cache}}}
	var extracting contract.DiskVolume
	stager := NewStager(cache, nas, nil, observingSweep{sweep, func() {
		extracting = SampleWrites(sweep, volumes)[0]
	}})
	in := contract.SharedInput{NAS: "corpus.tar.gz", SHA256: ref.SHA256, SizeBytes: ref.SizeBytes, Archive: "tar.gz", UnpackedBytes: int64(len(payload))}
	owner := contract.AttemptRef{Job: "archive", Attempt: 1}
	staged, err := stager.Stage(WithWriteOwner(t.Context(), owner), contract.Launch{SharedInputs: map[string]contract.SharedInput{"corpus": in}}, t.TempDir())
	if err != nil {
		t.Fatalf("12 MiB should fit a roughly 4 MiB archive and its 7 MiB tree: %v", err)
	}
	if !sampledAfterDownload {
		t.Fatal("unpack admission did not sample free space after the download")
	}
	var remaining uint64
	finished := 0
	for _, row := range extracting.Writes {
		if row.Owner != owner || row.Content != contract.SharedInputKey(in) {
			t.Fatalf("wrong archive ownership: %+v", row)
		}
		if row.Remaining == 0 && row.Peak >= uint64(len(archive)) {
			finished++
		}
		remaining += row.Remaining
	}
	if finished != 1 || remaining < 7*mib || remaining >= 8*mib || extracting.FreeBytes != 50e9+12*mib-uint64(len(archive)) {
		t.Fatalf("archive and tree receipts during extraction: %+v", extracting)
	}
	if len(SampleWrites(sweep, volumes)[0].Writes) != 0 {
		t.Fatal("archive reservations survived cleanup")
	}
	if got := readEnvFile(t, staged.Env, "MYCE_INPUT_CORPUS", "data/a.txt"); got != string(payload) {
		t.Fatal("unpacked artifact differs from the source")
	}
}

func TestStageArchiveAndManifestTreesFromTheNAS(t *testing.T) {
	ctx := context.Background()
	nas := t.TempDir()
	archive := tarGz(t, map[string]string{"data/a.txt": "alpha", "data/b.txt": "beta"})
	writeFile(t, nas+"/datasets/corpus.tar.gz", archive)
	writeFile(t, nas+"/trees/v1/x/one.bin", []byte("one"))
	writeFile(t, nas+"/trees/v1/two.bin", []byte("two"))
	tree := contract.FileManifest{"x/one.bin": refOf([]byte("one")), "two.bin": refOf([]byte("two"))}
	manifest, _ := json.Marshal(tree)
	writeFile(t, nas+"/trees/v1.manifest.json", manifest)

	ref := refOf(archive)
	launch := contract.Launch{SharedInputs: map[string]contract.SharedInput{
		"corpus":  {NAS: "datasets/corpus.tar.gz", SHA256: ref.SHA256, SizeBytes: ref.SizeBytes, Archive: "tar.gz", UnpackedBytes: 9},
		"inline":  {NAS: "trees/v1", Manifest: tree},
		"listed":  {NAS: "trees/v1", ManifestFile: "trees/v1.manifest.json", SHA256: refOf(manifest).SHA256, SizeBytes: int64(len(manifest)), UnpackedBytes: 6},
		"one_raw": {NAS: "trees/v1/two.bin", SHA256: refOf([]byte("two")).SHA256, SizeBytes: 3},
	}}
	sweep := NewSweeper(0)
	s := NewStager(t.TempDir(), nas, nil, sweep)
	work := t.TempDir()
	got, err := s.Stage(ctx, launch, work)
	if err != nil {
		t.Fatal(err)
	}
	if readEnvFile(t, got.Env, "MYCE_INPUT_CORPUS", "data/b.txt") != "beta" || readEnvFile(t, got.Env, "MYCE_INPUT_CORPUS", "data/latest") != "alpha" {
		t.Fatal("archive not unpacked")
	}
	if readEnvFile(t, got.Env, "MYCE_INPUT_INLINE", "x/one.bin") != "one" || readEnvFile(t, got.Env, "MYCE_INPUT_LISTED", "two.bin") != "two" {
		t.Fatal("manifest trees not staged")
	}
	if readEnvFile(t, got.Env, "MYCE_INPUT_ONE_RAW", "") != "two" {
		t.Fatal("single shared file not staged")
	}
	if got.Bytes == 0 {
		t.Fatal("a cold stage fetched nothing")
	}

	// A second attempt on this machine reads the verified cache, and the
	// cache counts as in use while either attempt folder exists.
	second := t.TempDir()
	again, err := s.Stage(ctx, launch, second)
	if err != nil || again.Bytes != 0 || again.Env["MYCE_INPUT_CORPUS"] != got.Env["MYCE_INPUT_CORPUS"] {
		t.Fatalf("warm stage: %+v %v", again, err)
	}
	for _, e := range s.Entries() {
		if !e.InUse {
			t.Fatalf("%s not in use while attempts read it", e.Key)
		}
	}

	// A retention change clears demand, but the native trim must still
	// respect each existing reader until custody releases its directory.
	for _, dir := range []string{work, second} {
		if err := os.RemoveAll(dir); err != nil {
			t.Fatal(err)
		}
		if err := sweep.Trim(ctx, s.root, true); err != nil {
			t.Fatal(err)
		}
		if dir == work && readEnvFile(t, again.Env, "MYCE_INPUT_CORPUS", "data/b.txt") != "beta" {
			t.Fatal("trim evicted an active reader")
		}
	}
	if keys := s.Cached(); len(keys) > 0 {
		t.Fatalf("retained released inputs: %v", keys)
	}

	// The archive's identity, not its bytes on the NAS, is what is verified.
	writeFile(t, nas+"/datasets/corpus.tar.gz", append(archive, 0))
	s2 := NewStager(t.TempDir(), nas, nil, nil)
	if cause := causeCode(t, func() error { _, err := s2.Stage(ctx, launch, t.TempDir()); return err }()); cause.Class != "integrity" {
		t.Fatalf("changed archive: %+v", cause)
	}
	missing := contract.Launch{SharedInputs: map[string]contract.SharedInput{"gone": {NAS: "datasets/absent.bin", SHA256: ref.SHA256, SizeBytes: 1}}}
	if cause := causeCode(t, func() error { _, err := s2.Stage(ctx, missing, t.TempDir()); return err }()); cause.Operation != "input_staging" || cause.Class != "not_found" {
		t.Fatalf("missing source: %+v", cause)
	}
	missing.SharedInputs["other"] = contract.SharedInput{NAS: "datasets/other.bin", SHA256: ref.SHA256, SizeBytes: 1}
	_, err = s2.Stage(ctx, missing, t.TempDir())
	for _, path := range []string{"datasets/absent.bin", "datasets/other.bin"} {
		found := false
		for _, e := range err.(interface{ Unwrap() []error }).Unwrap() {
			c := causeCode(t, e)
			found = found || c.LaunchFaultCode() == "input_not_found" && strings.Contains(c.Reason, path) && !strings.Contains(c.Reason, nas)
		}
		if !found {
			t.Errorf("staging did not report missing path %s", path)
		}
	}
}

func (q *queueSide) uploadedLaunch(t *testing.T, csv []byte) contract.Launch {
	t.Helper()
	var src bytes.Buffer
	tw := tar.NewWriter(&src)
	if err := tw.WriteHeader(&tar.Header{Name: "train.py", Typeflag: tar.TypeReg, Mode: 0o755, Size: 5}); err != nil {
		t.Fatal(err)
	}
	if _, err := tw.Write([]byte("print")); err != nil {
		t.Fatal(err)
	}
	if err := tw.Close(); err != nil {
		t.Fatal(err)
	}
	return contract.Launch{
		Source: ptr(q.storeBytes(t, src.Bytes())),
		Inputs: contract.FileManifest{"data/in.csv": q.storeBytes(t, csv), "cfg.json": q.storeBytes(t, []byte("{}"))},
	}
}

// Inputs overlay a source sent in parts, even one whose name sorts before the
// parts' names. The source's files share one time however long its parts take,
// or make rebuilds what was committed as up to date.
func TestStageSourceInParts(t *testing.T) {
	q := newQueueSide(t)
	part := func(last bool, names ...string) contract.FileRef {
		var out bytes.Buffer
		tw := tar.NewWriter(&out)
		var err error
		for _, name := range names {
			err = errors.Join(err, tw.WriteHeader(&tar.Header{Name: name, Typeflag: tar.TypeReg, Mode: 0o644, Size: 6}))
			_, werr := tw.Write([]byte("source"))
			err = errors.Join(err, werr)
		}
		if err = errors.Join(err, tw.Flush()); last {
			err = errors.Join(err, tw.WriteHeader(&tar.Header{Typeflag: tar.TypeXGlobalHeader,
				PAXRecords: map[string]string{"MYCE.parts": "digest"}}), tw.Close())
		}
		if err != nil {
			t.Fatal(err)
		}
		return q.storeBytes(t, out.Bytes())
	}
	source := part(true, "z.py")
	inputs := contract.FileManifest{
		contract.SourceBundle + ".000": part(false, ".claude/x", "a.py"),
		contract.SourceBundle + ".001": part(false, "lib/b.py"),
		".claude/x":                    q.storeBytes(t, []byte("input")),
	}
	want := map[string]string{".claude/x": "input", "a.py": "source", "lib/b.py": "source", "z.py": "source"}

	var records bytes.Buffer
	desc := manifest.Header{Launch: contract.Launch{Ref: contract.AttemptRef{Job: "job", Attempt: 1}}}
	pinned := maps.Clone(inputs)
	pinned[contract.SourceBundle] = source
	for _, name := range slices.Sorted(maps.Keys(pinned)) {
		if err := errors.Join(desc.Files[manifest.Shared].Add(int64(len(name)), sha256.Sum256([]byte(name)), pinned[name]),
			manifest.WriteFile(&records, name, pinned[name])); err != nil {
			t.Fatal(err)
		}
	}
	version, header, err := desc.Encode()
	if err != nil {
		t.Fatal(err)
	}
	pin := desc.Launch
	pin.Pin, pin.InputFile = &version, filepath.Join(t.TempDir(), "pin")
	writeFile(t, pin.InputFile, append(header, records.Bytes()...))

	for name, l := range map[string]contract.Launch{"launch": {Source: &source, Inputs: inputs}, "pinned": pin} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				dir := t.TempDir()
				sw := NewSweeper(0).(*sweeper)
				sw.disk = roomy
				delayed := false
				slow := observingSweep{sw, func() {
					if delayed {
						return
					}
					extracted := 0
					for _, name := range []string{"z.py", "a.py", "lib/b.py"} {
						if _, err := os.Stat(filepath.Join(dir, name)); err == nil {
							extracted++
						}
					}
					if extracted == 1 {
						delayed = true
						time.Sleep(2 * time.Second)
					}
				}}
				tr := NewTransfer(q.srv.URL, "secret-token", &http.Client{Transport: rivalTransport(q.directReads)})
				staged, err := NewStager(t.TempDir(), "", tr, slow).Stage(t.Context(), l, dir)
				if err != nil {
					t.Fatal(err)
				}
				if got := staged.SlowestInput; got.Bytes != uint64(inputs[contract.SourceBundle+".000"].SizeBytes) ||
					got.Total < 2*time.Second || got.Wait+got.Fetch >= got.Total {
					t.Fatalf("slowest input should be the source part whose extraction paused: %+v", got)
				}
				if !delayed {
					t.Fatal("staging never paused between source parts")
				}
				got, times := map[string]string{}, map[time.Time]bool{}
				err = fs.WalkDir(os.DirFS(dir), ".", func(p string, d fs.DirEntry, err error) error {
					if err != nil || d.IsDir() {
						return err
					}
					data, err := os.ReadFile(filepath.Join(dir, p))
					got[p] = string(data)
					if info, ierr := d.Info(); ierr != nil {
						err = errors.Join(err, ierr)
					} else if got[p] == "source" {
						times[info.ModTime()] = true
					}
					return err
				})
				if err != nil || !maps.Equal(got, want) {
					t.Fatalf("work folder %v, want %v (%v)", got, want, err)
				}
				if len(times) != 1 {
					t.Fatalf("files of one source have %d times, want one: %v", len(times), times)
				}
			})
		})
	}
}

// A launch is refused on Owes before anything is evicted, so it may never ask
// for more than staging then gets by with.
func TestStagingOwesNoMoreThanItNeeds(t *testing.T) {
	q, nas := newQueueSide(t), t.TempDir()
	launch := q.uploadedLaunch(t, bytes.Repeat([]byte("a"), 300<<10))
	launch.Inputs["more/twice.bin"] = launch.Inputs["data/in.csv"]
	for i := range 20 { // which take far less than the room asked for each
		launch.Inputs[fmt.Sprintf("a/b/c/%d.json", i)] = launch.Inputs["cfg.json"]
	}
	tree := bytes.Repeat([]byte("b"), 200<<10)
	writeFile(t, nas+"/tree/one.bin", tree)
	launch.SharedInputs = map[string]contract.SharedInput{"tree": {NAS: "tree", Manifest: contract.FileManifest{"one.bin": refOf(tree)}}}
	const total = 1000 * gib
	for _, warm := range []string{"", "cached", "replayed private"} {
		if warm == "replayed private" {
			launch.WorkerData = contract.WorkerDataEphemeral
		}
		stage := func(lent, room uint64) (written, held uint64, err error) {
			root, home := t.TempDir(), t.TempDir()
			work := filepath.Join(home, "work")
			if warm != "" {
				if _, err := NewStager(root, nas, q.t, nil).Stage(t.Context(), launch, work); err != nil {
					t.Fatal(err)
				}
				if err := os.RemoveAll(work); err != nil {
					t.Fatal(err)
				}
			}
			if err := os.Mkdir(work, 0o755); err != nil {
				t.Fatal(err)
			}
			sweep := NewSweeper(lent).(*sweeper)
			s := NewStager(root, nas, q.t, sweep)
			clones := s.clones(work)
			used := func() uint64 {
				n := treeBytes(root) + treeBytes(filepath.Join(home, "scratch"))
				if !clones {
					n += treeBytes(work)
				}
				return n
			}
			before := used()
			sweep.disk = func(string) (uint64, uint64, error) {
				return Floor(total) + room - min(room, used()-min(used(), before)), total, nil
			}
			written, held, err = s.Owes(t.Context(), launch, work)
			if err != nil || written == 0 || held == 0 {
				t.Fatalf("owes %d and %d: %v", written, held, err)
			}
			_, err = s.Stage(t.Context(), launch, work)
			return written, held, err
		}
		written, held, err := stage(0, gib)
		if err != nil {
			t.Fatal(err)
		}
		if _, _, err := stage(0, written-1); !errors.Is(err, ErrNoRoom) {
			t.Errorf("%q: owed %d of disk, but staged in less: %v", warm, written, err)
		}
		if _, _, err := stage(held-1, gib); !errors.Is(err, ErrNoRoom) {
			t.Errorf("%q: owed %d of the reservation, but staged in less: %v", warm, held, err)
		}
	}
}

func TestStagingOwesIncludesUnpackingAKeptSource(t *testing.T) {
	q := newQueueSide(t)
	launch := contract.Launch{Source: q.uploadedLaunch(t, nil).Source}
	s := NewStager(t.TempDir(), "", q.t, NewSweeper(0))
	keeper := s.Keep(true)
	work := t.TempDir()
	if _, err := s.Stage(t.Context(), launch, t.TempDir()); err != nil {
		t.Fatal(err)
	}
	written, held, err := s.Owes(t.Context(), launch, work)
	if err != nil || written == 0 || held == 0 {
		t.Fatalf("cached source owes %d written and %d held: %v", written, held, err)
	}
	if err := keeper.fetch(t.Context(), *launch.Source); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(filepath.Join(s.root, contract.FileKey(*launch.Source))); err != nil {
		t.Fatal(err)
	}
	gotWritten, gotHeld, err := s.Owes(t.Context(), launch, work)
	if err != nil || gotWritten != written || gotHeld != held {
		t.Fatalf("kept source owes %d written and %d held, want %d and %d: %v", gotWritten, gotHeld, written, held, err)
	}
}

func TestStageUploadedInputsAndSourceThenCollectSkipsThem(t *testing.T) {
	ctx := context.Background()
	q := newQueueSide(t)
	launch := q.uploadedLaunch(t, []byte("a,b\n"))
	s := NewStager(t.TempDir(), "", q.t, nil)
	reserved := contract.Launch{Inputs: contract.FileManifest{".myce-inputs.json": launch.Inputs["cfg.json"]}}
	if _, err := s.Stage(ctx, reserved, t.TempDir()); err == nil || !strings.Contains(causeCode(t, err).Reason, "inputs.json") {
		t.Fatalf("reserved manifest needs an actionable name: %v", err)
	}
	work := t.TempDir()
	started := time.Now()
	if staged, err := s.Stage(ctx, launch, work); err != nil || staged.Eval != nil {
		t.Fatalf("ordinary stage: eval %v, err %v", staged.Eval, err)
	}
	finished := time.Now()
	if b, _ := os.ReadFile(work + "/data/in.csv"); string(b) != "a,b\n" {
		t.Fatalf("input %q", b)
	}
	if info, err := os.Stat(work + "/train.py"); err != nil || info.Mode().Perm()&0o100 == 0 {
		t.Fatalf("source not unpacked with its mode: %v", err)
	} else {
		// Extraction dates an undated source two seconds before the unpack,
		// rounded down to the second and shared across the source tree.
		earliest := started.Add(-2 * time.Second).Truncate(time.Second)
		latest := finished.Add(-2 * time.Second).Truncate(time.Second)
		if modified := info.ModTime(); modified.Before(earliest) || modified.After(latest) {
			t.Fatalf("undated source mtime = %v, want %v through %v", modified, earliest, latest)
		}
	}
	tool := q.storeBytes(t, []byte("#!/bin/sh"))
	tool.Executable = true
	if _, err := s.Stage(ctx, contract.Launch{Inputs: contract.FileManifest{"tool": tool}}, work); err != nil {
		t.Fatal(err)
	}
	back := filepath.Join(t.TempDir(), "tool")
	if err := q.t.Get(ctx, tool, back); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{filepath.Join(work, "tool"), back} {
		if info, err := os.Stat(name); err != nil || info.Mode().Perm()&0o100 == 0 {
			t.Fatalf("%s lost its executable bit: %v", name, err)
		}
	}
	// The job's copy is its own.
	if err := os.WriteFile(work+"/cfg.json", []byte("changed"), 0o644); err != nil {
		t.Fatal(err)
	}
	if b, _ := os.ReadFile(filepath.Join(s.root, "files", launch.Inputs["cfg.json"].SHA256)); string(b) != "{}" {
		t.Fatal("a job's write reached the cache")
	}
	if err := s.Remove(ctx, contract.FileKey(*launch.Source)); err == nil {
		t.Fatal("eviction took a source still held by an attempt")
	}
	writeFile(t, work+"/data/out.csv", []byte("result"))
	launch.Outputs = map[string]string{"data/": ""}
	out, err := Collect(work, launch)
	if err != nil || len(out) != 1 || out[0] != "data/out.csv" {
		t.Fatalf("collected %v %v", out, err)
	}

	t.Run("pinned overrides and dependencies", func(t *testing.T) {
		desc := manifest.Header{Launch: contract.Launch{Ref: contract.AttemptRef{Job: "job", Attempt: 1},
			Class: "eval", Sidecars: []contract.Sidecar{{Name: "engine"}}}}
		var records bytes.Buffer
		add := func(group int, name string, ref contract.FileRef) {
			if err := desc.Files[group].Add(int64(len(name)), sha256.Sum256([]byte(name)), ref); err != nil {
				t.Fatal(err)
			}
			if err := manifest.WriteFile(&records, name, ref); err != nil {
				t.Fatal(err)
			}
		}
		add(manifest.Shared, contract.SourceBundle, *launch.Source)
		add(manifest.Shared, "cfg.json", launch.Inputs["cfg.json"])
		add(manifest.Shared, "data/in.csv", launch.Inputs["data/in.csv"])
		add(manifest.Overlay, "cfg.json", q.storeBytes(t, []byte("piece")))
		add(manifest.Overlay, "data/in.csv", q.storeBytes(t, []byte("shadow")))
		add(manifest.Dependency, "data/in.csv", q.storeBytes(t, []byte("dependency")))
		version, header, err := desc.Encode()
		if err != nil {
			t.Fatal(err)
		}
		file := filepath.Join(t.TempDir(), "pin")
		data := append(header, records.Bytes()...)
		writeFile(t, file, data)
		l := desc.Launch
		l.Pin, l.InputFile = &version, file
		dir := t.TempDir()
		staged, err := s.Stage(ctx, l, dir)
		eval := staged.Eval
		if err != nil || eval == nil || eval.Source != *launch.Source || eval.LaunchSHA256 != version.Digest ||
			len(eval.Files) != 2 || eval.Files["cfg.json"] != refOf([]byte("piece")) || eval.Files["data/in.csv"] != refOf([]byte("dependency")) {
			t.Fatalf("witness did not use the final override and dependency: %+v, err %v", eval, err)
		}
		for name, want := range map[string]string{"cfg.json": "piece", "train.py": "print", "data/in.csv": "dependency"} {
			if raw, err := os.ReadFile(filepath.Join(dir, name)); err != nil || string(raw) != want {
				t.Fatalf("stage %s: %q %v", name, raw, err)
			}
		}
		writeFile(t, filepath.Join(dir, "data/out.csv"), []byte("result"))
		l.Outputs = map[string]string{"data/": ""}
		if got, err := Collect(dir, l); err != nil || len(got) != 1 || got[0] != "data/out.csv" {
			t.Fatalf("inputs escaped into outputs: %v %v", got, err)
		}
		data[len(data)-2] ^= 1
		writeFile(t, file, data)
		dir = t.TempDir()
		if _, err := s.Stage(ctx, l, dir); err == nil {
			t.Fatal("accepted corrupted launch pin")
		}
		if entries, err := os.ReadDir(dir); err != nil || len(entries) != 0 {
			t.Fatal("wrote work files before verification")
		}
	})
	expired := contract.Launch{Inputs: contract.FileManifest{"x": refOf([]byte("never stored"))}}
	if cause := causeCode(t, func() error { _, err := s.Stage(ctx, expired, t.TempDir()); return err }()); cause.Class != "not_found" {
		t.Fatalf("missing upload: %+v", cause)
	}
	staging := filepath.Join(s.root, "tmp")
	if entries, err := os.ReadDir(staging); err != nil || len(entries) != 0 {
		t.Fatalf("failed transfer left staging: %v, %v", entries, err)
	}
	leftover := filepath.Join(staging, "abandoned.myce-part")
	writeFile(t, leftover, []byte("partial"))
	s.staging.RLock()
	if err := s.PruneStaging(); err != nil {
		t.Fatal(err)
	}
	s.staging.RUnlock()
	if _, err := os.Stat(leftover); err != nil {
		t.Fatal("prune disturbed active staging", err)
	}
	if err := s.PruneStaging(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(leftover); !os.IsNotExist(err) {
		t.Fatal("abandoned staging was retained", err)
	}
}

func ptr[T any](v T) *T { return &v }

func gitBlob(data string) string {
	h := sha1.New()
	fmt.Fprintf(h, "blob %d\x00%s", len(data), data)
	return hex.EncodeToString(h.Sum(nil))
}

type pacedHub struct {
	interval     time.Duration
	chunk, count int
}

func (p pacedHub) RoundTrip(req *http.Request) (*http.Response, error) {
	reader, writer := io.Pipe()
	go func() {
		defer writer.Close()
		chunk := make([]byte, p.chunk)
		for range p.count {
			select {
			case <-req.Context().Done():
				writer.CloseWithError(context.Cause(req.Context()))
				return
			case <-time.After(p.interval):
				if _, err := writer.Write(chunk); err != nil {
					return
				}
			}
		}
	}()
	return &http.Response{StatusCode: http.StatusOK, Body: reader}, nil
}

func TestSnapshotProgress(t *testing.T) {
	for _, tc := range []struct {
		name      string
		stream    pacedHub
		wantBytes int64
		wantTime  time.Duration
		wantErr   error
	}{
		{"trickle", pacedHub{59 * time.Second, 1, 5}, 1, time.Minute, errStalled},
		{"slow healthy", pacedHub{5 * time.Second, 6 << 10, 40}, 240 << 10, 200 * time.Second, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				h := hub{endpoint: defaultHub, idle: maxRetransmit, hc: &http.Client{Transport: tc.stream}, moved: &meter{}}
				start := time.Now()
				res, err := h.get(t.Context(), defaultHub)
				if err != nil {
					t.Fatal(err)
				}
				defer res.Body.Close()
				n, err := io.Copy(io.Discard, res.Body)
				if n != tc.wantBytes || time.Since(start) != tc.wantTime || err != tc.wantErr {
					t.Fatalf("got %d bytes in %v, error %v", n, time.Since(start), err)
				}
			})
		})
	}
}

func TestStalledSnapshotReleasesDiskForBuild(t *testing.T) {
	for _, stage := range []string{"headers", "body"} {
		t.Run(stage, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				rev := strings.Repeat("ab", 20)
				downloading := make(chan struct{})
				started := sync.OnceFunc(func() { close(downloading) })
				hc := &http.Client{Transport: rivalTransport(func(req *http.Request) (*http.Response, error) {
					if strings.HasPrefix(req.URL.Path, "/api/") {
						listing := fmt.Sprintf(`{"sha":"%s","siblings":[{"rfilename":"model","size":%d,"blobId":"%s"}]}`, rev, 2*mib, gitBlob("test"))
						return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(listing))}, nil
					}
					if stage == "headers" {
						started()
						<-req.Context().Done()
						return nil, context.Cause(req.Context())
					}
					reader, writer := io.Pipe()
					go func() {
						if _, err := io.WriteString(writer, "a"); err != nil {
							writer.CloseWithError(err)
							return
						}
						started()
						<-req.Context().Done()
						writer.CloseWithError(context.Cause(req.Context()))
					}()
					return &http.Response{StatusCode: http.StatusOK, Body: reader}, nil
				})}
				root := t.TempDir()
				dev, err := device(root)
				if err != nil {
					t.Fatal(err)
				}
				sweep := NewSweeper(0).(*sweeper)
				sweep.disk = func(string) (uint64, uint64, error) {
					return 50e9 + 3*mib, 1000 * gib, nil
				}
				stager := NewStager(root, "", nil, sweep, WithHub(defaultHub, "", hc))
				stager.hub.idle = 250 * time.Millisecond
				ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
				defer cancel()
				result := make(chan error, 1)
				work := t.TempDir()
				go func() {
					_, _, err := stager.model(ctx, contract.ModelSnapshot{Repo: "org/model", Revision: rev}, work, false)
					result <- err
				}()
				select {
				case <-ctx.Done():
					t.Fatal("download did not start")
				case <-downloading:
				case err := <-result:
					t.Fatalf("download did not reach body: %v", err)
				}
				sweep.spaceMu.Lock()
				pending := sweep.pendingLocked(dev)
				sweep.spaceMu.Unlock()
				want := 3*mib - pending
				if _, err := sweep.Reserve(ctx, contract.DiskWrite{Path: filepath.Join(root, "build"), Bytes: 2 * mib}); !errors.Is(err, ErrNoRoom) || ReservationRoom(err, 2*mib) != want {
					t.Fatalf("expected %d bytes left during the snapshot, got %d: %v", want, ReservationRoom(err, 2*mib), err)
				}
				if err := <-result; !errors.Is(err, errStalled) || ctx.Err() != nil {
					t.Fatalf("stalled transfer did not cancel independently: %v", err)
				}
				hold, err := sweep.Reserve(ctx, contract.DiskWrite{Path: filepath.Join(root, "build"), Bytes: 2 * mib})
				if err != nil {
					t.Fatalf("build could not retry after cancellation: %v", err)
				}
				hold.Release()
			})
		})
	}
}

func TestStageSlowestInputIncludesModelPublicCheck(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		revision := strings.Repeat("ab", 20)
		const model = "model weights"
		const delay = 2 * time.Second
		checks := 0
		hub := &http.Client{Transport: rivalTransport(func(req *http.Request) (*http.Response, error) {
			w := httptest.NewRecorder()
			switch req.URL.Path {
			case "/api/models/org/model/revision/" + revision:
				checks++
				if checks == 1 {
					time.Sleep(delay)
				}
				fmt.Fprintf(w, `{"sha":%q,"private":false,"gated":false,"siblings":[{"rfilename":"weights","size":%d,"blobId":%q}]}`, revision, len(model), gitBlob(model))
			case "/org/model/resolve/" + revision + "/weights":
				fmt.Fprint(w, model)
			case "/api/models/org/other/revision/" + revision:
				fmt.Fprintf(w, `{"sha":%q,"private":false,"gated":false,"siblings":[{"rfilename":"weights","size":1,"blobId":%q}]}`, revision, gitBlob("x"))
			case "/org/other/resolve/" + revision + "/weights":
				time.Sleep(time.Second)
				fmt.Fprint(w, "x")
			default:
				w.WriteHeader(http.StatusNotFound)
			}
			return w.Result(), nil
		})}
		s := NewStager(t.TempDir(), "", nil, nil, WithHub("https://hub.example", "", hub))
		staged, err := s.Stage(t.Context(), contract.Launch{
			WorkerData: contract.WorkerDataEphemeral,
			Models: map[string]contract.ModelSnapshot{
				"model": {Repo: "org/model", Revision: revision},
				"other": {Repo: "org/other", Revision: revision},
			},
		}, filepath.Join(t.TempDir(), "work"))
		if err != nil {
			t.Fatal(err)
		}
		if got := staged.SlowestInput; !got.Tree || got.Bytes != uint64(len(model)) || got.Total != delay || got.Fetch != delay || got.Wait != 0 {
			t.Fatalf("slowest input = %+v, want the model delayed by its public check", got)
		}
	})
}

func TestStageModelSnapshotFromTheHub(t *testing.T) {
	rev := strings.Repeat("ab", 20)
	weights := pattern(70_000)
	config := `{"layers":2}`
	var auth []string
	var gated any = false
	hubSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		auth = append(auth, r.Header.Get("Authorization"))
		switch r.URL.Path {
		case "/api/models/org/tiny/revision/" + rev:
			json.NewEncoder(w).Encode(map[string]any{"sha": rev, "private": false, "gated": gated, "siblings": []any{
				map[string]any{"rfilename": "config.json", "size": len(config), "blobId": gitBlob(config)},
				map[string]any{"rfilename": "model.safetensors", "size": 1, "blobId": strings.Repeat("0", 40),
					"lfs": map[string]any{"sha256": refOf(weights).SHA256, "size": len(weights)}},
				map[string]any{"rfilename": "README.md", "size": 3, "blobId": gitBlob("hey")},
			}})
		case "/org/tiny/resolve/" + rev + "/config.json":
			w.Write([]byte(config))
		case "/org/tiny/resolve/" + rev + "/model.safetensors":
			w.Write(weights)
		case "/api/models/org/gated/revision/" + rev:
			w.WriteHeader(http.StatusForbidden)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer hubSrv.Close()
	tokenFile := t.TempDir() + "/hf_token"
	writeFile(t, tokenFile, []byte("hub-secret\n"))
	s := NewStager(t.TempDir(), "", nil, nil, WithHub(hubSrv.URL, tokenFile, hubSrv.Client()))
	ctx := context.Background()
	launch := contract.Launch{Models: map[string]contract.ModelSnapshot{
		"tiny": {Repo: "org/tiny", Revision: rev, Files: []string{"config.json", "model.safetensors"}}}}
	got, err := s.Stage(ctx, launch, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if readEnvFile(t, got.Env, "MYCE_MODEL_TINY", "config.json") != config || readEnvFile(t, got.Env, "MYCE_MODEL_TINY", "model.safetensors") != string(weights) {
		t.Fatal("snapshot files differ")
	}
	if _, err := os.Stat(filepath.Join(got.Env["MYCE_MODEL_TINY"], "README.md")); !os.IsNotExist(err) {
		t.Fatal("an unselected file was fetched")
	}
	for _, a := range auth {
		if a != "Bearer hub-secret" {
			t.Fatalf("hub request without the worker-local token: %q", a)
		}
	}
	calls := len(auth)
	if again, err := s.Stage(ctx, launch, t.TempDir()); err != nil || again.Bytes != 0 || len(auth) != calls {
		t.Fatalf("a cached snapshot asked the hub again: %v", err)
	}
	attempt := t.TempDir()
	launch.WorkerData = contract.WorkerDataEphemeral
	shared, err := s.Stage(ctx, launch, filepath.Join(attempt, "work"))
	if err != nil || shared.Bytes != 0 || shared.Env["MYCE_MODEL_TINY"] != got.Env["MYCE_MODEL_TINY"] ||
		!slices.Equal(shared.SharedModels, []string{"org/tiny@" + rev}) {
		t.Fatalf("an ephemeral job did not reuse the cached model: %+v, %v", shared, err)
	}
	// A public model joins the cache from an ephemeral job too. One that
	// needs access, or any on a machine that keeps nothing, stays private.
	fresh := NewStager(t.TempDir(), "", nil, nil, WithHub(hubSrv.URL, tokenFile, hubSrv.Client()))
	if first, err := fresh.Stage(ctx, launch, filepath.Join(t.TempDir(), "work")); err != nil || first.Bytes == 0 || len(first.SharedModels) != 1 {
		t.Fatalf("first public model: %+v, %v", first, err)
	}
	if again, err := fresh.Stage(ctx, launch, filepath.Join(t.TempDir(), "work")); err != nil || again.Bytes != 0 {
		t.Fatalf("the public model was downloaded again: %+v, %v", again, err)
	}
	keepsNothing := launch
	keepsNothing.NoRetainedData = true
	if out, err := s.Stage(ctx, keepsNothing, filepath.Join(t.TempDir(), "work")); err != nil || out.Bytes == 0 || len(out.SharedModels) != 0 {
		t.Fatalf("a machine that keeps nothing used the shared cache: %+v, %v", out, err)
	}
	retained := contract.Launch{Models: launch.Models}
	public := NewStager(t.TempDir(), "", nil, nil, WithHub(hubSrv.URL, tokenFile, hubSrv.Client()))
	if err := public.Prefetch(ctx, PublicModelsOnly(ctx), retained); err != nil || len(public.Cached()) != 1 {
		t.Fatalf("public prefetch: %v, %v", public.Cached(), err)
	}
	gated = "manual"
	s2 := NewStager(t.TempDir(), "", nil, nil, WithHub(hubSrv.URL, tokenFile, hubSrv.Client()))
	calls = len(auth)
	cause := causeCode(t, s2.Prefetch(ctx, PublicModelsOnly(ctx), retained))
	if cause.Code != "model_requires_launch" || len(auth) != calls+1 || len(s2.Entries()) != 0 {
		t.Fatalf("restricted prefetch: %+v, requests %d, entries %v", cause, len(auth)-calls, s2.Entries())
	}
	private, err := s2.Stage(ctx, launch, filepath.Join(attempt, "work"))
	if err != nil {
		t.Fatal(err)
	}
	path := private.Env["MYCE_MODEL_TINY"]
	rel, err := filepath.Rel(attempt, path)
	if err != nil || !filepath.IsLocal(rel) || rel == "." ||
		readEnvFile(t, private.Env, "MYCE_MODEL_TINY", "config.json") != config {
		t.Fatalf("ephemeral model was not staged in the attempt: %q", path)
	}
	if len(private.SharedModels) != 0 || len(s2.Cached()) != 0 {
		t.Fatalf("a gated model entered the shared cache: %v", s2.Cached())
	}
	if err := os.RemoveAll(attempt); err != nil {
		t.Fatal(err)
	}
	if readEnvFile(t, got.Env, "MYCE_MODEL_TINY", "model.safetensors") != string(weights) {
		t.Fatal("ephemeral cleanup removed the pre-existing shared model")
	}

	refused := contract.Launch{Models: map[string]contract.ModelSnapshot{"g": {Repo: "org/gated", Revision: rev}}}
	if cause := causeCode(t, func() error { _, err := s.Stage(ctx, refused, t.TempDir()); return err }()); cause.Code != "model_snapshot_access" {
		t.Fatalf("gated: %+v", cause)
	}
	short := contract.Launch{Models: map[string]contract.ModelSnapshot{"s": {Repo: "org/tiny", Revision: "main"}}}
	if cause := causeCode(t, func() error { _, err := s.Stage(ctx, short, t.TempDir()); return err }()); cause.Code != "model_snapshot_revision" {
		t.Fatalf("branch name: %+v", cause)
	}
}

// Crash at the extractor's cancellation point between real entries.
type crashAfterFile struct {
	context.Context
	pattern string
}

func (c crashAfterFile) Err() error {
	if names, _ := filepath.Glob(c.pattern); len(names) == 1 {
		os.Exit(73)
	}
	return c.Context.Err()
}

func TestCrashDuringExtraction(t *testing.T) {
	root := os.Getenv("MYCE_TEST_EXTRACT_CRASH_ROOT")
	child := root != ""
	if !child {
		root = t.TempDir()
		archive := tarGz(t, map[string]string{"data/a.txt": "a", "data/b.txt": "b"})
		writeFile(t, filepath.Join(root, "corpus.tar.gz"), archive)
		cmd := exec.Command(os.Args[0], "-test.run=^TestCrashDuringExtraction$")
		cmd.Env = append(os.Environ(), "MYCE_TEST_EXTRACT_CRASH_ROOT="+root)
		out, err := cmd.CombinedOutput()
		if exit, ok := err.(*exec.ExitError); !ok || exit.ExitCode() != 73 {
			t.Fatalf("crash injection: %v %s", err, out)
		}
	}
	data, err := os.ReadFile(filepath.Join(root, "corpus.tar.gz"))
	if err != nil {
		t.Fatal(err)
	}
	ref := refOf(data)
	in := contract.SharedInput{NAS: "corpus.tar.gz", SHA256: ref.SHA256, SizeBytes: ref.SizeBytes, Archive: "tar.gz", UnpackedBytes: 2}
	cache := filepath.Join(root, "cache")
	archives := func() []string {
		names, err := filepath.Glob(filepath.Join(cache, "tmp", "tree-*", "data.archive"))
		if err != nil {
			t.Fatal(err)
		}
		return names
	}
	sw := NewSweeper(0).(*sweeper)
	sw.disk = func(string) (uint64, uint64, error) { return 48 * gib, 1000 * gib, nil }
	ctx := t.Context()
	if child {
		ctx = crashAfterFile{ctx, filepath.Join(cache, "tmp", "tree-*", "data", "data", "*.txt")}
	}
	stage := NewStager(cache, root, nil, sw)
	if !child {
		names := archives()
		if len(names) != 1 {
			t.Fatal("crash dropped the live archive")
		}
		partial, err := filepath.Glob(filepath.Join(filepath.Dir(names[0]), "data", "data", "*.txt"))
		if err != nil || len(partial) != 1 || len(stage.Cached()) != 0 {
			t.Fatalf("partial extraction was published: %v %v", partial, err)
		}
		if err := stage.PruneStaging(); err != nil || len(archives()) != 0 {
			t.Fatalf("recovery did not settle staging: %v", err)
		}
	}
	got, err := stage.Stage(ctx, contract.Launch{SharedInputs: map[string]contract.SharedInput{"corpus": in}}, filepath.Join(root, "work"))
	if err != nil || child {
		t.Fatalf("stage: %v", err)
	}
	if readEnvFile(t, got.Env, "MYCE_INPUT_CORPUS", "data/a.txt") != "a" || readEnvFile(t, got.Env, "MYCE_INPUT_CORPUS", "data/b.txt") != "b" || len(sw.reserved) != 0 {
		t.Fatal("retry failed to publish exactly the clean tree and release its holds")
	}
}

func TestConcurrentStageRepairsCorruptShard(t *testing.T) {
	q := newQueueSide(t)
	data := pattern(128 << 10)
	ref := q.storeBytes(t, data)
	job := contract.Launch{Inputs: contract.FileManifest{"target/weights.gguf": ref}}
	cache := t.TempDir()
	s := NewStager(cache, "", q.t, NewSweeper(0))
	stage := func(want int64) {
		t.Helper()
		before := q.store.index.served.Load()
		var group sync.WaitGroup
		for range 3 {
			dir := t.TempDir()
			group.Go(func() {
				if _, err := s.Stage(t.Context(), job, dir); err != nil {
					t.Error(err)
					return
				}
				if got, err := hashFile(filepath.Join(dir, "target/weights.gguf")); err != nil || got != ref {
					t.Errorf("wrong staged shard %v, %v", got, err)
				}
			})
		}
		group.Wait()
		if got := q.store.index.served.Load() - before; !carried(got, want) {
			t.Fatalf("served %d bytes, want %d", got, want)
		}
	}
	stage(ref.SizeBytes)
	stage(0)
	path := filepath.Join(cache, contract.FileKey(ref))
	kept := keptPath(cache, ref.SHA256)
	if err := os.MkdirAll(filepath.Dir(kept), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Link(path, kept); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(path, 0o644); err != nil {
		t.Fatal(err)
	}
	data[0] ^= 1
	writeFile(t, path, data)
	// The queue sees the same paths and lengths even after a restart.
	s = NewStager(cache, "", q.t, NewSweeper(0))
	stage(ref.SizeBytes)
	if got, err := hashFile(kept); !os.IsNotExist(err) && (err != nil || got != ref) {
		t.Fatalf("corrupt kept link remains %v, %v", got, err)
	}
	// A good kept copy can outlive cache eviction. Never discard it
	// because a launch got the size wrong or a hash was cancelled.
	if err := os.Link(path, kept); err != nil && !os.IsExist(err) {
		t.Fatal(err)
	}
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	wrong := ref
	wrong.SizeBytes++
	if _, err := s.Stage(t.Context(), contract.Launch{Inputs: contract.FileManifest{"bad": wrong}}, t.TempDir()); !errors.Is(err, ErrIntegrity) {
		t.Fatalf("inconsistent length: %v", err)
	}
	cancelled, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := s.Stage(cancelled, job, t.TempDir()); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled stage: %v", err)
	}
	if got, err := hashFile(kept); err != nil || got != ref {
		t.Fatalf("lost good kept copy %v, %v", got, err)
	}
	stage(0)

	// On a volume without hard links, keeping the shard moves the
	// only local copy. It must still stage when the source is offline.
	cache = t.TempDir()
	sw := NewSweeper(0).(*sweeper)
	s = NewStager(cache, "", offlineTransfer{}, sw)
	s.link = func(string, string) error { return errors.ErrUnsupported }
	k := s.Keep(true)
	data[0] ^= 1
	writeFile(t, filepath.Join(cache, contract.FileKey(ref)), data)
	if err := k.fetch(t.Context(), ref); err != nil {
		t.Fatal(err)
	}
	disk := sw.disk
	sw.disk = func(string) (uint64, uint64, error) { return 0, 1000 * gib, nil }
	_, err := s.Stage(t.Context(), job, t.TempDir())
	if cause, ok := CauseOf(err); !ok || cause.Class != "storage_full" || len(s.Entries()) != 0 || len(sw.reserved) != 0 {
		t.Fatalf("unbudgeted local copy or wrong refusal: %v, %v", cause, err)
	}
	sw.disk = disk
	stage(0)
	if len(k.Entries()) != 1 || len(s.Entries()) != 1 {
		t.Fatal("separate kept and cache copies must both be charged")
	}
}

type offlineTransfer struct{ contract.Transfer }

func (offlineTransfer) Get(context.Context, contract.FileRef, string) error {
	return errors.New("source is offline")
}

// The acceptance for #3378: a waiting job's inputs fetched ahead of its
// start leave it nothing to fetch, and the fetch ahead is not a read.
func TestPrefetchedJobStartsWithNothingToFetch(t *testing.T) {
	ctx := context.Background()
	q := newQueueSide(t)
	launch := q.uploadedLaunch(t, make([]byte, mib))
	sweep := NewSweeper(0)
	s := NewStager(t.TempDir(), "", q.t, sweep)
	if err := s.Prefetch(ctx, ctx, launch); err != nil {
		t.Fatal(err)
	}
	for _, e := range s.Entries() {
		if e.InUse {
			t.Fatalf("a finished prefetch left %s in use", e.Key)
		}
	}
	if v := sweep.(*sweeper).assets.Value(contract.FileKey(launch.Inputs["data/in.csv"]), mib, 0); v != 0 {
		t.Fatalf("a fetch ahead of need counted as a read: value %g", v)
	}
	Ran(sweep)
	staged, err := s.Stage(ctx, launch, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if staged.Bytes != 0 {
		t.Fatalf("the job fetched %d bytes after its inputs were prefetched", staged.Bytes)
	}
}

// An output a waiting job reads is adopted into the producer's cache even
// on a machine that lends nothing for kept files, and a later attempt there
// stages it without a fetch (the stager has no transfer at all).
func TestWantedOutputStagesWithoutFetch(t *testing.T) {
	s := NewStager(t.TempDir(), "", nil, NewSweeper(0))
	path := filepath.Join(t.TempDir(), "out.bin")
	data := pattern(1 << 16)
	writeFile(t, path, data)
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	ref := refOf(data)
	if s.Adopt(t.Context(), f, false).SHA256 != "" || len(s.Cached()) != 0 {
		t.Fatal("adopted an output nothing reads on a machine that keeps no files")
	}
	if s.Adopt(t.Context(), f, true) != ref {
		t.Fatal("did not adopt an output a waiting job reads")
	}
	if got := s.Cached(); len(got) != 1 || got[0] != contract.FileKey(ref) {
		t.Fatalf("cached %v", got)
	}
	child := t.TempDir()
	st, err := s.Stage(t.Context(), contract.Launch{Inputs: contract.FileManifest{"in.bin": ref}}, child)
	if err != nil || st.Bytes != 0 {
		t.Fatalf("staged %d bytes, %v", st.Bytes, err)
	}
	if got, err := os.ReadFile(filepath.Join(child, "in.bin")); err != nil || !bytes.Equal(got, data) {
		t.Fatalf("child input: %v", err)
	}
}

// Large copies ahead of need once filled a machine's network until its
// check-ins timed out. They make way for a starting job and for a full link,
// but the job copies at full speed, and so does what it needs.
func TestCopiesAheadOfNeedMakeWay(t *testing.T) {
	const size = 64 * mib
	nas := t.TempDir()
	launch := func(name string) contract.Launch {
		data := bytes.Repeat([]byte(name[:1]), size)
		writeFile(t, nas+"/"+name, data)
		ref := refOf(data)
		return contract.Launch{SharedInputs: map[string]contract.SharedInput{"video": {NAS: name, SHA256: ref.SHA256, SizeBytes: size}}}
	}
	ahead, other := launch("ahead"), launch("other")
	type rig struct {
		*Stager
		ctx, next context.Context
		stop, end context.CancelFunc
		asked     int
		done      chan error
	}
	// start copies ahead of need until the queue is asked a second time, and
	// leaves that question open until reply is closed.
	const usual = 5 * time.Millisecond
	start := func(t *testing.T, reply chan struct{}, late func(n int) bool) *rig {
		r := &rig{Stager: NewStager(t.TempDir(), nas, nil, NewSweeper(0)), done: make(chan error, 1)}
		r.ctx, r.stop = context.WithCancel(t.Context())
		r.next, r.end = context.WithCancel(r.ctx)
		r.giveWay.ask = func(context.Context) time.Duration { return usual }
		r.Idle(t.Context())
		r.giveWay.ask = func(context.Context) time.Duration {
			r.asked++
			n := r.asked
			if n > 1 {
				<-reply
			}
			if late(n) {
				return 4 * usual
			}
			return usual
		}
		go func() { r.done <- r.Prefetch(r.ctx, r.next, ahead) }()
		synctest.Wait()
		return r
	}
	quick := func(n int) bool { return n == 1 } // but for the first, so the second is waited for
	stage := func(t *testing.T, r *rig, l contract.Launch) {
		t.Helper()
		if _, err := r.Stage(t.Context(), l, t.TempDir()); err != nil {
			t.Fatal(err)
		}
	}
	for name, run := range map[string]func(*testing.T){
		"a starting job asks nothing and waits for nothing": func(t *testing.T) {
			reply := make(chan struct{})
			r := start(t, reply, quick)
			stage(t, r, other)
			if r.asked != 2 || len(r.Cached()) != 1 {
				t.Fatalf("asked %d times, cached %v", r.asked, r.Cached())
			}
			close(reply)
			if err := <-r.done; err != nil || len(r.Cached()) != 2 {
				t.Fatalf("the copy ahead never went on: %v, cached %v", err, r.Cached())
			}
		},
		"what a starting job needs stops making way": func(t *testing.T) {
			reply := make(chan struct{})
			r := start(t, reply, quick)
			stage(t, r, ahead)
			if err := <-r.done; err != nil || r.asked != 2 {
				t.Fatalf("%v after asking %d times", err, r.asked)
			}
			close(reply)
		},
		"stands aside while a job starts": func(t *testing.T) {
			reply := make(chan struct{})
			r := start(t, reply, quick)
			started := r.giveWay.needs(context.WithValue(t.Context(), startingKey{}, true), r.keyLock("another"))
			close(reply)
			synctest.Wait()
			if r.asked > 2 || len(r.done) != 0 {
				t.Fatalf("went on beside a starting job: asked %d times", r.asked)
			}
			started()
			if err := <-r.done; err != nil {
				t.Fatal(err)
			}
		},
		"asks rarely with spare network and after each MiB on a full link": func(t *testing.T) {
			reply := make(chan struct{})
			close(reply)
			r := start(t, reply, quick)
			if err := <-r.done; err != nil || r.asked > 2+size/askEvery {
				t.Fatalf("quiet: %v, asked %d times for %d MiB", err, r.asked, size/mib)
			}
			r = start(t, reply, func(int) bool { return true })
			if err := <-r.done; err != nil || r.asked != size/mib {
				t.Fatalf("full: %v, asked %d times for %d MiB", err, r.asked, size/mib)
			}
		},
		"late is against the machine's usual reply": func(t *testing.T) {
			for _, usual := range []time.Duration{5 * time.Millisecond, 400 * time.Millisecond} {
				s := NewStager(t.TempDir(), nas, nil, NewSweeper(0))
				g := s.giveWay
				idle := func(took time.Duration) {
					g.ask = func(context.Context) time.Duration { return took }
					s.Idle(t.Context())
				}
				for range 3 {
					idle(usual)
				}
				idle(100 * usual) // another machine's traffic
				idle(100 * usual)
				copying := g.needs(t.Context(), s.keyLock("ahead"))
				for range 9 {
					idle(100 * usual) // this machine's own
				}
				copying()
				reply := make(chan time.Duration)
				g.ask, g.full = func(context.Context) time.Duration { return <-reply }, false
				took := func() chan bool {
					done := make(chan bool, 1)
					go func() { g.took(t.Context(), &entry{}, askEvery); done <- g.full }()
					synctest.Wait()
					return done
				}
				took()
				time.Sleep(usual)
				if done := took(); len(done) != 1 || <-done {
					t.Fatalf("usually %v: waited for a reply that wasn't late", usual)
				}
				time.Sleep(3 * usual)
				done := took()
				if len(done) != 0 {
					t.Fatalf("usually %v: went on although the reply was late", usual)
				}
				reply <- 4 * usual
				if !<-done {
					t.Fatalf("usually %v: a late reply left the link counted as spare", usual)
				}
				done = took()
				reply <- usual
				if <-done {
					t.Fatalf("usually %v: a usual reply left the link counted as full", usual)
				}
			}
		},
		"a replaced copy arrives and a stopped one ends": func(t *testing.T) {
			reply := make(chan struct{})
			r := start(t, reply, quick)
			r.end()
			close(reply)
			if err := <-r.done; err != nil || len(r.Cached()) != 1 {
				t.Fatalf("replaced: %v, cached %v", err, r.Cached())
			}
			reply = make(chan struct{})
			r = start(t, reply, quick)
			r.stop()
			if err := <-r.done; !errors.Is(err, context.Canceled) || len(r.Cached()) != 0 {
				t.Fatalf("stopped: %v, cached %v", err, r.Cached())
			}
			close(reply)
		},
		"a replaced copy ends when a job lacks the room it holds": func(t *testing.T) {
			for name, ask := range map[string]func(*rig) error{
				"write":  func(r *rig) error { return CheckHeadroom(t.Context(), r.sweep, r.root, size) },
				"launch": func(r *rig) error { return CheckReach(t.Context(), r.sweep, r.root, size) },
			} {
				reply := make(chan struct{})
				r := start(t, reply, quick)
				r.sweep.(*sweeper).disk = func(path string) (uint64, uint64, error) {
					var written uint64
					filepath.WalkDir(r.root, func(_ string, d fs.DirEntry, err error) error {
						if err == nil && d.Type().IsRegular() {
							if info, err := d.Info(); err == nil {
								written += uint64(info.Size())
							}
						}
						return nil
					})
					return Floor(1<<40) + size + size/2 - written, 1 << 40, nil
				}
				if err := ask(r); !errors.Is(err, ErrNoRoom) {
					t.Fatalf("%s: took the room of the copy for the next job: %v", name, err)
				}
				r.end()
				key := contract.SharedInputKey(ahead.SharedInputs["video"])
				release := Claim(r.sweep, []string{key})
				if err := ask(r); !errors.Is(err, ErrNoRoom) || len(r.done) != 0 {
					t.Fatalf("%s: ended a copy that a launch will read: %v", name, err)
				}
				release()
				if err := ask(r); err != nil {
					t.Fatalf("%s: a replaced copy kept its room: %v", name, err)
				}
				if err := <-r.done; !errors.Is(err, context.Canceled) {
					t.Fatal(err)
				}
				close(reply)
			}
		},
	} {
		t.Run(name, func(t *testing.T) { synctest.Test(t, run) })
	}
}

func TestModelResume(t *testing.T) {
	for _, mode := range []string{"stop", "restart", "corrupt", "ignore range", "evict", "rollback"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			weights := pattern(4 << 20)
			const prefix = 2 << 20
			rev := strings.Repeat("a", 40)
			model := contract.ModelSnapshot{Repo: "org/model", Revision: rev}
			launch := contract.Launch{Models: map[string]contract.ModelSnapshot{"test": model}}
			var mu sync.Mutex
			var ranges []string
			configs := 0
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if strings.HasPrefix(r.URL.Path, "/api/") {
					fmt.Fprintf(w, `{"sha":%q,"siblings":[{"rfilename":"config","size":3,"blobId":%q},{"rfilename":"weights","lfs":{"size":%d,"sha256":%q}}]}`, rev, gitBlob("cfg"), len(weights), refOf(weights).SHA256)
					return
				}
				mu.Lock()
				if strings.HasSuffix(r.URL.Path, "config") {
					configs++
					mu.Unlock()
					io.WriteString(w, "cfg")
					return
				}
				ranges = append(ranges, r.Header.Get("Range"))
				first := len(ranges) == 1
				mu.Unlock()
				if first {
					w.Write(weights[:prefix])
					w.(http.Flusher).Flush()
					<-r.Context().Done()
					return
				}
				if mode == "ignore range" {
					w.Write(weights)
					return
				}
				data := weights
				if r.Header.Get("Range") != "" {
					w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", prefix, len(weights)-1, len(weights)))
					w.WriteHeader(http.StatusPartialContent)
					data = data[prefix:]
				}
				if mode == "corrupt" {
					data = bytes.Clone(data)
					data[0] ^= 1
				}
				w.Write(data)
			}))
			defer srv.Close()
			defer cancel()
			root := t.TempDir()
			open := func() *Stager { return NewStager(root, "", nil, NewSweeper(0), WithHub(srv.URL, "", srv.Client())) }
			s := open()
			var progress ModelProgress
			done := make(chan error, 2)
			go func() { done <- s.Prefetch(ctx, progress.Track(ctx), launch) }()
			deadline := time.Now().Add(10 * time.Second)
			var report contract.InputFetch
			for report.Done != prefix+3 {
				progress.Report(&report)
				if time.Now().After(deadline) {
					t.Fatalf("download stalled: %+v", report)
				}
				time.Sleep(time.Millisecond)
			}
			if report.Total != uint64(len(weights))+3 || report.ETA <= 0 {
				t.Fatalf("progress %+v", report)
			}
			if entries := s.Entries(); len(entries) != 1 || !entries[0].InUse || len(s.Cached()) != 0 {
				t.Fatalf("live partial: %+v", entries)
			}
			cancel()
			if err := <-done; err == nil {
				t.Fatal("interrupted download succeeded")
			}
			if mode == "restart" {
				s = open()
				if err := s.PruneStaging(); err != nil {
					t.Fatal(err)
				}
			}
			entries := s.Entries()
			if len(entries) != 1 || entries[0].InUse || entries[0].ProtectionKey != contract.ModelKey(model) {
				t.Fatalf("idle partial: %+v", entries)
			}
			if mode == "rollback" {
				// The previous release removes every entry under tmp.
				if err := os.RemoveAll(filepath.Join(root, "tmp")); err != nil || len(s.Entries()) != 0 || treeBytes(root) >= prefix {
					t.Fatalf("orphan after rollback: %v", err)
				}
				return
			}
			if mode == "evict" {
				if ok, err := s.RemoveIfUnchanged(t.Context(), entries[0]); err != nil || !ok || len(s.Entries()) != 0 {
					t.Fatalf("eviction %v %v", ok, err)
				}
				return
			}
			go func() { done <- s.Prefetch(t.Context(), t.Context(), launch) }()
			if mode == "corrupt" {
				if err := <-done; !errors.Is(err, ErrIntegrity) || len(s.Cached()) != 0 {
					t.Fatalf("wrong digest: %v %v", err, s.Cached())
				}
				mu.Lock()
				defer mu.Unlock()
				if !slices.Equal(ranges, []string{"", fmt.Sprintf("bytes=%d-", prefix), ""}) {
					t.Fatalf("expected one clean retry after digest mismatch, got %q", ranges)
				}
				return
			}
			go func() { done <- s.Prefetch(t.Context(), t.Context(), launch) }()
			for range 2 {
				if err := <-done; err != nil {
					t.Fatal(err)
				}
			}
			start := time.Now()
			got, err := s.Stage(t.Context(), launch, t.TempDir())
			elapsed := time.Since(start)
			if err != nil || got.Bytes != 0 || elapsed > 2*time.Second || len(s.Entries()) != 1 {
				t.Fatalf("warm launch: %v %d %v %+v", err, got.Bytes, elapsed, s.Entries())
			}
			mu.Lock()
			defer mu.Unlock()
			if configs != 1 || !slices.Equal(ranges, []string{"", fmt.Sprintf("bytes=%d-", prefix)}) {
				t.Fatalf("configs %d, ranges %v", configs, ranges)
			}
			t.Logf("resume %v, warm staging %s, %d bytes fetched at launch", ranges, elapsed, got.Bytes)
		})
	}
}

// Recreate the crash window between making the tree read-only and rename.
// Both names refer to the same empty inode until startup prunes the dead tree.
func TestEmptyModelPartAfterCrash(t *testing.T) {
	root := t.TempDir()
	model := contract.ModelSnapshot{Repo: "org/empty", Revision: strings.Repeat("a", 40)}
	digest := gitBlob("")
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.HasPrefix(r.URL.Path, "/api/") {
			t.Error("refetched empty part")
		}
		fmt.Fprintf(w, `{"sha":%q,"siblings":[{"rfilename":"empty","size":0,"blobId":%q}]}`, model.Revision, digest)
	}))
	defer srv.Close()
	part := filepath.Join(root, "tmp", "partial", filepath.Base(contract.ModelKey(model)), sha256Hex([]byte("empty\x00"+digest)))
	writeFile(t, part, nil)
	link := filepath.Join(root, "tmp", "tree-interrupted", "data", "empty")
	if err := os.MkdirAll(filepath.Dir(link), 0755); err != nil {
		t.Fatal(err)
	}
	if err := os.Link(part, link); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(link, 0444); err != nil {
		t.Fatal(err)
	}
	s := NewStager(root, "", nil, nil, WithHub(srv.URL, "", srv.Client()))
	if err := s.PruneStaging(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(link); !os.IsNotExist(err) {
		t.Fatal("dead tree survived")
	}
	if _, err := os.Stat(part); err != nil {
		t.Fatal(err)
	}
	if _, _, err := s.model(t.Context(), model, t.TempDir(), false); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(s.Cached(), []string{contract.ModelKey(model)}) {
		t.Fatal("did not publish empty file")
	}
}
