package author

import (
	"archive/tar"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"math/rand/v2"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/files"
	"mycelium/v7/localfs"
)

func TestSnapshotDistinguishesEmptyFileFromEmptyArchive(t *testing.T) {
	dir := t.TempDir()
	t.Chdir(dir)
	writeFiles(t, dir, map[string]string{
		"adapter.yaml": "project: sample\nentries:\n  report:\n    source: {snapshot: source.tar}\n    run: {command: [echo]}\n",
		"source.tar":   "",
	})
	adapter := filepath.Join(dir, "adapter.yaml")
	ctx := t.Context()
	if _, release, err := LockEntry(ctx, adapter, "report", contract.Overrides{}); err == nil {
		release()
		t.Error("accepted a zero-byte snapshot as a tar archive")
	} else if !strings.Contains(err.Error(), "snapshot is empty") {
		t.Errorf("wrong refusal: %v", err)
	}
	var archive bytes.Buffer
	if err := tar.NewWriter(&archive).Close(); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "source.tar"), archive.Bytes(), 0o600); err != nil {
		t.Fatal(err)
	}
	sub, _ := freezeEntry(t, adapter, "report", contract.Overrides{})
	if err := files.UntarFile(ctx, sub.Source, t.TempDir(), false, int64(archive.Len())); err != nil {
		t.Fatalf("could not stage valid empty tar: %v", err)
	}
}

func TestSnapshotRecoversLegacyEmptySnapshotReceipt(t *testing.T) {
	dir := t.TempDir()
	t.Chdir(dir)
	adapter := filepath.Join(dir, "adapter.yaml")
	snapshot := filepath.Join(dir, "source.tar")
	writeFiles(t, dir, map[string]string{
		"adapter.yaml": "project: sample\nentries:\n  report:\n    source: {snapshot: source.tar}\n    run: {command: [echo]}\n",
		"source.tar":   "",
	})
	ctx := t.Context()
	p, root, err := readEntry(t.Context(), adapter, "report", nil)
	if err != nil {
		t.Fatal(err)
	}
	pl, err := newPlan(ctx, root, p, contract.Overrides{})
	if err != nil {
		t.Fatal(err)
	}
	ref, err := identifyFile(ctx, snapshot)
	if err != nil {
		t.Fatal(err)
	}
	// The previous client keyed the zero-byte input as-is but froze a
	// canonical empty tar. Seed the same receipt using that canonical tar.
	key := "profile-" + digest(struct {
		Intent, Source string
		Inputs         contract.FileManifest
	}{pl.intent, "snapshot:" + sourceDigest(ref), contract.FileManifest{}})
	var archive bytes.Buffer
	if err := tar.NewWriter(&archive).Close(); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(snapshot, archive.Bytes(), 0o600); err != nil {
		t.Fatal(err)
	}
	original, release := freezeEntry(t, adapter, "report", contract.Overrides{Key: key})
	release()
	if err := os.Truncate(snapshot, 0); err != nil {
		t.Fatal(err)
	}
	retry := func(t *testing.T) {
		t.Helper()
		sub, done := freezeEntry(t, adapter, "report", contract.Overrides{})
		defer done()
		if sub.Receipt != original.Receipt || sub.Spec.SubmissionKey != key ||
			contract.SubmissionFingerprint(sub.Spec) != contract.SubmissionFingerprint(original.Spec) {
			t.Fatalf("retry changed the saved submission: %s", sub.Spec.SubmissionKey)
		}
	}
	t.Run("pending", retry)
	if err := RecordJob(original.Receipt, contract.Job{ID: "fixture", State: contract.StateSucceeded}); err != nil {
		t.Fatal(err)
	}
	t.Run("acknowledged", retry)
}

// A small change to a large project sends only the parts it touches, and the
// parts unpack to the project as it is on disk.
func TestSourceInParts(t *testing.T) {
	t.Chdir(t.TempDir())
	random := rand.NewChaCha8([32]byte{})
	write := func(name string, size int64) {
		t.Helper()
		data, err := io.ReadAll(io.LimitReader(random, size))
		if err == nil {
			err = os.WriteFile(name, data, 0o644)
		}
		if err != nil {
			t.Fatal(err)
		}
	}
	if err := os.Mkdir("src", 0o755); err != nil {
		t.Fatal(err)
	}
	for i := range 400 {
		write(fmt.Sprintf("src/%03d.py", i), 100<<10)
	}
	write("src/m.py", 9<<10)
	write("src/model.bin", 20<<20)
	if err := os.WriteFile("adapter.yaml", []byte("project: sample\nentries:\n  report:\n    source: {directory: src}\n    run: {command: [echo]}\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	held := map[string]bool{}
	send := func() (total, sent int64) {
		t.Helper()
		sub, _ := freezeEntry(t, "adapter.yaml", "report", contract.Overrides{})
		if sub.Source == "" || len(sub.LocalInputs)+1 != len(sub.Spec.Files) {
			t.Fatalf("uploads %q and %v don't cover %v", sub.Source, sub.LocalInputs, sub.Spec.Files)
		}
		work := t.TempDir()
		for name, ref := range sub.Spec.Files {
			at := sub.LocalInputs[name]
			if name == contract.SourceBundle {
				at = sub.Source
			}
			if got, err := identifyFile(t.Context(), at); err != nil || got != (contract.FileRef{SHA256: ref.SHA256, SizeBytes: ref.SizeBytes}) {
				t.Fatalf("%s is %v, want %v (%v)", name, got, ref, err)
			}
			if err := files.UntarFile(t.Context(), at, work, false, ref.SizeBytes); err != nil {
				t.Fatal(err)
			}
			total += ref.SizeBytes
			if !held[ref.SHA256] {
				sent += ref.SizeBytes
			}
			held[ref.SHA256] = true
		}
		names, err := os.ReadDir("src")
		if err != nil {
			t.Fatal(err)
		}
		for _, name := range names {
			want, err := os.ReadFile(filepath.Join("src", name.Name()))
			got, gerr := os.ReadFile(filepath.Join(work, name.Name()))
			if err != nil || gerr != nil || !bytes.Equal(got, want) {
				t.Fatalf("%s differs after unpacking (%v, %v)", name.Name(), err, gerr)
			}
		}
		if unpacked, err := os.ReadDir(work); err != nil || len(unpacked) != len(names) {
			t.Fatalf("unpacked %d files, want %d (%v)", len(unpacked), len(names), err)
		}
		return total, sent
	}
	if total, sent := send(); sent != total {
		t.Fatalf("first run sent %d of %d", sent, total)
	}
	for _, change := range []struct {
		name string
		size int64
	}{{"src/200.py", 101 << 10}, {"src/200b.py", 5 << 10}, {"src/m.py", 10 << 10}} { // the last comes just before a large file
		write(change.name, change.size)
		if total, sent := send(); sent > 2*maxPart {
			t.Errorf("changing %s sent %d of %d bytes again", change.name, sent, total)
		} else {
			t.Logf("changing %s sent %d of %d bytes", change.name, sent, total)
		}
	}
}

// A submission reads every part of its source, wherever the project is.
func TestEveryPartIsRead(t *testing.T) {
	for _, name := range []string{"plain", "proj [v2]", "proj [v2"} {
		dir := filepath.Join(t.TempDir(), name)
		writeFiles(t, dir, map[string]string{"id_rsa": "key", "main.py": "import lib\n", "lib.py": "", "z.bin": strings.Repeat("z", 6<<20)})
		for _, args := range [][]string{{"init", "-q"}, {"add", "-A"}, {"-c", "user.name=f", "-c", "user.email=f@example.invalid", "commit", "-q", "-m", "f"}} {
			if out, err := exec.Command("git", append([]string{"-C", dir}, args...)...).CombinedOutput(); err != nil {
				t.Fatalf("git %v: %v %s", args, err, out)
			}
		}
		t.Chdir(dir)
		freeze := func() error {
			_, release, err := Portable(t.Context(), PortableOptions{Command: []string{"python3", "main.py"}, Project: "p", Discovery: &Discovery{}}, contract.Overrides{})
			if err == nil {
				release()
			}
			return err
		}
		if err := freeze(); err == nil || !strings.Contains(err.Error(), "id_rsa looks like a credential") {
			t.Errorf("in %q a committed key was not refused: %v", name, err)
		}
		writeFiles(t, dir, map[string]string{"adapter.yaml": "project: sample\nentries:\n  report:\n    source: {directory: .}\n    run: {command: [echo]}\n"})
		checkEntry := func(want string) {
			t.Helper()
			_, release, err := LockEntry(t.Context(), "adapter.yaml", "report", contract.Overrides{})
			if err == nil {
				release()
			}
			if err == nil || !strings.Contains(err.Error(), want) || strings.Contains(err.Error(), "fabricated") {
				t.Errorf("in %q want %q, got %v", name, want, err)
			}
		}
		checkEntry("id_rsa looks like a credential")
		if err := os.Remove("id_rsa"); err != nil {
			t.Fatal(err)
		}
		writeFiles(t, dir, map[string]string{"zz/.npmrc": "_authToken=fabricated"})
		checkEntry("zz/.npmrc holds a password or token")
		writeFiles(t, dir, map[string]string{"zz/.npmrc": "_authToken=${TOKEN}", "id_rsa.pub": "public"})
		freezeEntry(t, "adapter.yaml", "report", contract.Overrides{})
		if err := freeze(); err != nil {
			t.Errorf("in %q: %v", name, err)
		}
	}
}

// freezeLink writes a large file and then a link, and returns their parts.
func freezeLink(t *testing.T, stage, target string) contract.FileManifest {
	t.Helper()
	p, err := newParts(stage, "")
	if err != nil {
		t.Fatal(err)
	}
	b := &bundle{parts: p, tw: tar.NewWriter(p), names: map[string]bool{}, links: map[string]string{}}
	err = errors.Join(b.file("large", 0o644, partSize, bytes.NewReader(make([]byte, partSize))), b.link("link", target))
	ref, ferr := p.finish(b.tw)
	if err = errors.Join(err, ferr); err != nil {
		t.Fatal(err)
	}
	p.refs[contract.SourceBundle] = ref
	return p.refs
}

func TestLinkAfterALargeFile(t *testing.T) {
	stageA, stageB := t.TempDir(), t.TempDir()
	a, b := freezeLink(t, stageA, "one"), freezeLink(t, stageB, "two")
	first := contract.FirstSourcePart
	if a[first] != b[first] || len(a) != 3 || len(b) != 3 {
		t.Fatalf("changing a link changed the large file before it: %v, %v", a, b)
	}
	for _, tc := range []struct {
		stage, target string
		files         contract.FileManifest
	}{{stageA, "one", a}, {stageB, "two", b}} {
		source, closeSource, err := openSource(tc.stage, tc.files)
		if err != nil {
			t.Fatal(err)
		}
		reader := tar.NewReader(source)
		if _, err := reader.Next(); err != nil {
			closeSource()
			t.Fatalf("missing large file: %v", err)
		}
		link, err := reader.Next()
		closeSource()
		if err != nil || link.Name != "link" || link.Typeflag != tar.TypeSymlink || link.Linkname != tc.target {
			t.Fatalf("archived link = %+v, %v, want symlink to %q", link, err, tc.target)
		}
	}
}

func TestMissingPart(t *testing.T) {
	stage := t.TempDir()
	files := freezeLink(t, stage, "one")
	_, done, err := openSource(stage, files)
	if err != nil {
		t.Fatal(err)
	}
	done()
	if err := os.Remove(filepath.Join(stage, stagedSource+".000001")); err != nil {
		t.Fatal(err)
	}
	if _, _, err := openSource(stage, files); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("read a source without one of its parts: %v", err)
	}
}

// A pending receipt can predate the check. Its frozen bytes, not the
// checkout at retry time, are what the client will send.
func TestRetryChecksFrozenSource(t *testing.T) {
	dir := t.TempDir()
	t.Chdir(dir)
	writeFiles(t, dir, map[string]string{
		"adapter.yaml":   "project: sample\nentries:\n  report:\n    source: {directory: src}\n    run: {command: [echo]}\n",
		"src/id_rsa.pub": "public",
		"id_rsa":         "fixture",
	})
	o := contract.Overrides{Key: "fixed", Inputs: map[string]string{"fixture": "id_rsa"}}
	sub, release := freezeEntry(t, "adapter.yaml", "report", o)
	release()
	var r receipt
	if err := readJSON(sub.Receipt, &r); err != nil {
		t.Fatal(err)
	}
	// Recreate an older client's unchecked archive with the same intent.
	writeFiles(t, dir, map[string]string{"src/id_rsa": "fabricated"})
	pl := plan{root: dir, selected: selected{Source: source{Directory: "src"}}}
	if err := os.Remove(sub.Source); err != nil {
		t.Fatal(err)
	}
	parts, _, _, err := pl.writeSource(t.Context(), filepath.Dir(sub.Source), "")
	if err != nil {
		t.Fatal(err)
	}
	r.Spec.Files[contract.SourceBundle] = parts[contract.SourceBundle]
	if err := writeJSON(sub.Receipt, r); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove("src/id_rsa"); err != nil {
		t.Fatal(err)
	}
	_, done, err := LockEntry(t.Context(), "adapter.yaml", "report", o)
	if err == nil {
		done()
	}
	if err == nil || !strings.Contains(err.Error(), "id_rsa looks like a credential") {
		t.Fatalf("retry missed credential in saved source: %v", err)
	}
}

func TestCachedPartIsCopiedBeforeUse(t *testing.T) {
	stage, cache := t.TempDir(), t.TempDir()
	old := []byte("cached source bytes")
	if err := os.WriteFile(filepath.Join(cache, "000000"), old, 0600); err != nil {
		t.Fatal(err)
	}
	if err := localfs.Clone(filepath.Join(cache, "000000"), filepath.Join(stage, "probe")); err != nil {
		t.Skipf("no copy-on-write support: %v", err)
	}
	p, err := newParts(stage, cache)
	if err != nil {
		t.Fatal(err)
	}
	if !p.matching {
		p.out.Close()
		t.Fatal("did not clone cached part")
	}
	if err := os.WriteFile(filepath.Join(cache, "000000"), []byte("during comparison"), 0600); err != nil {
		t.Fatal(err)
	}
	if got, err := os.ReadFile(filepath.Join(stage, stagedSource)); err != nil || !bytes.Equal(got, old) {
		t.Fatalf("clone before writing: %q %v", got, err)
	}
	if _, err := p.Write(old); err != nil {
		t.Fatal(err)
	}
	if _, err := p.close(); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(cache, "000000"), []byte("changed cache"), 0600); err != nil {
		t.Fatal(err)
	}
	got, err := os.ReadFile(filepath.Join(stage, stagedSource))
	if err != nil || string(got) != string(old) {
		t.Fatalf("pending source changed with cache: %q, %v", got, err)
	}
}

func TestBusySourceCacheFallsBackToPrivateFreeze(t *testing.T) {
	t.Chdir(project(t, "synth", true))
	lock := filepath.Join(".git", "myce-source.lock")
	release, err := lockCheckout(t.Context(), lock, nil, "", "")
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	// Measure just the lock, excluding Git discovery and freezing.
	pl := plan{root: "."}
	stage := t.TempDir()
	start := time.Now()
	if _, unlock := pl.lockSource(ctx, stage); unlock != nil {
		unlock()
		t.Fatal("acquired the busy source lock")
	}
	if elapsed := time.Since(start); elapsed > 4*time.Second {
		t.Fatalf("one-second source lock wait took %v", elapsed)
	}
	sub, done, err := LockEntry(ctx, "", "", contract.Overrides{Key: "private"})
	if err != nil {
		t.Fatal(err)
	}
	defer done()
	if _, err := os.Stat(sub.Source); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(".git", "myce-source")); !os.IsNotExist(err) {
		t.Fatalf("published despite lock: %v", err)
	}
}

func TestSourceArchiveUsesTrackedAttributes(t *testing.T) {
	dir := project(t, "synth", true)
	t.Chdir(dir)
	writeFiles(t, dir, map[string]string{
		".gitattributes": "tracked.txt export-ignore\n",
		"tracked.txt":    "ignored by the project",
		"system.txt":     "keep",
		"configured.txt": "keep",
		"local.txt":      "keep",
	})
	gitRun := func(args ...string) {
		t.Helper()
		if out, err := git(t.Context(), dir, args...).CombinedOutput(); err != nil {
			t.Fatalf("git %v: %v: %s", args, err, out)
		}
	}
	if err := os.Chmod(filepath.Join(dir, "configured.txt"), 0755); err != nil {
		t.Fatal(err)
	}
	gitRun("add", "-A")
	gitRun("update-index", "--chmod=+x", "configured.txt")
	gitRun("-c", "user.name=t", "-c", "user.email=t@example.invalid", "commit", "-qm", "attributes")
	attrs := t.TempDir()
	writeFiles(t, attrs, map[string]string{
		"system": "system.txt export-ignore\n", "configured": "configured.txt export-ignore\n",
		"gitconfig": "[tar]\n    umask = 0777\n",
	})
	t.Setenv("GIT_CONFIG_GLOBAL", filepath.Join(attrs, "gitconfig"))
	t.Setenv("GIT_ATTR_SYSTEM", filepath.Join(attrs, "system"))
	gitRun("config", "core.attributesFile", filepath.Join(attrs, "configured"))
	writeFiles(t, dir, map[string]string{".git/info/attributes": "local.txt export-ignore\ntracked.txt -export-ignore\n"})

	sub, release := freezeEntry(t, "", "", contract.Overrides{})
	defer release()
	archive, closeArchive, err := openSource(filepath.Dir(sub.Source), sub.Spec.Files)
	if err != nil {
		t.Fatal(err)
	}
	defer closeArchive()
	seen := map[string]int64{}
	r := tar.NewReader(archive)
	for {
		h, err := r.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		seen[h.Name] = h.Mode
	}
	if seen["tracked.txt"] != 0 || seen["system.txt"] == 0 || seen["configured.txt"]&0111 == 0 || seen["local.txt"] == 0 {
		t.Fatalf("archive did not use only the tracked attributes: %v", seen)
	}
}
