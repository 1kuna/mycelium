package files

import (
	"archive/tar"
	"context"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"mycelium/v7/contract"
)

// Pairs that some disks take for one name and others don't.
var alike = [][]string{
	{"src/a", "src/b"},
	{"src/Makefile", "src/makefile"},
	{"Src/a", "src/b"},
	{"caf\u00e9.txt", "cafe\u0301.txt"},
	{"d/\u00c5/x", "d/\u212b/y"},
	{"\u03c3", "\u03c2"},
	{"stra\u00dfe", "strasse"},
	{"\u1e9e", "\u00df"},
	{"\u212aelvin", "kelvin"},
	{"\ufb01le", "file"},
	{"\u0130", "i\u0307"},
	{"\u0131", "i"},
	{"\uff21", "A"},
	{"\u0410", "\u0430"},
	{"a", "a "},
	{"\U00010400", "\U00010428"},
	{"data", "data/x"},
}

func packed(t *testing.T, at string, names []string) {
	t.Helper()
	f, err := os.Create(at)
	if err != nil {
		t.Fatal(err)
	}
	w := tar.NewWriter(f)
	for _, n := range names {
		h := &tar.Header{Name: n, Typeflag: tar.TypeReg, Mode: 0o644, Size: int64(len(n))}
		if n == "data" {
			h = &tar.Header{Name: n, Typeflag: tar.TypeDir, Mode: 0o755}
		}
		if err := w.WriteHeader(h); err != nil {
			t.Fatal(err)
		}
		if h.Size != 0 {
			_, _ = w.Write([]byte(n))
		}
	}
	if err := errors.Join(w.Close(), f.Close()); err != nil {
		t.Fatal(err)
	}
}

// What this disk would merge is refused, by the disk's own judgement: the
// files are really unpacked, and each must be there under its exact name with
// its own contents.
func TestNamesThatThisDiskMerges(t *testing.T) {
	merged := 0
	for _, names := range alike {
		dir := t.TempDir()
		at := filepath.Join(dir, "source.tar")
		packed(t, at, names)
		a, err := newApart(dir, contract.GuestUnsuited("input_staging", ""))
		if err != nil {
			t.Fatal(err)
		}
		said := a.archive(context.Background(), at, false)
		a.Close()
		out := filepath.Join(dir, "out")
		if err := os.Mkdir(out, 0o755); err != nil {
			t.Fatal(err)
		}
		kept := UntarFile(context.Background(), at, out, false, 1<<20) == nil
		found := map[string]bool{}
		_ = filepath.WalkDir(out, func(p string, e fs.DirEntry, err error) error {
			rel, _ := filepath.Rel(out, p)
			n := filepath.ToSlash(rel)
			b, _ := os.ReadFile(p)
			found[n] = err == nil && (e.IsDir() || string(b) == n)
			return nil
		})
		for _, n := range names {
			kept = kept && found[n]
		}
		if kept != (said == nil) {
			t.Errorf("%+q: the disk keeps both: %v, but the answer was %v", names, kept, said)
		}
		if said != nil {
			merged++
			if c, ok := CauseOf(said); !ok || c.Code != contract.CauseGuestUnsuited || c.Reason == "" || c.GuestVersion != contract.GuestVersion {
				t.Errorf("%+q: %v", names, said)
			}
		}
		if left, _ := filepath.Glob(filepath.Join(dir, ".myce-names-*")); len(left) != 0 {
			t.Errorf("left behind: %v", left)
		}
	}
	t.Logf("this disk merges %d of %d", merged, len(alike))
}

// A shared folder that an older release unpacked, and that lost a file then, is
// not used again.
func TestAMergedTreeInTheCacheIsNotUsed(t *testing.T) {
	probe := t.TempDir()
	if err := os.WriteFile(filepath.Join(probe, "a"), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(probe, "A")); err != nil {
		t.Skip("this disk keeps both")
	}
	nas, cache := t.TempDir(), t.TempDir()
	in := contract.SharedInput{Archive: "tar", NAS: "in.tar", UnpackedBytes: 1 << 20}
	packed(t, filepath.Join(nas, in.NAS), []string{"Data.txt", "data.txt"})
	b, err := os.ReadFile(filepath.Join(nas, in.NAS))
	if err != nil {
		t.Fatal(err)
	}
	in.SHA256, in.SizeBytes = sha256Hex(b), int64(len(b))
	s := NewStager(cache, nas, nil, nil)
	if err := os.MkdirAll(filepath.Join(cache, contract.SharedInputKey(in)), 0o755); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		_, _, err := s.shared(t.Context(), in, t.TempDir(), true)
		if c, ok := CauseOf(err); !ok || c.Code != contract.CauseGuestUnsuited || !strings.Contains(c.Reason, "ata.txt") {
			t.Fatalf("used: %v", err)
		}
	}
}

// folds skips where the disk keeps names apart.
func folds(t *testing.T) {
	d := t.TempDir()
	writeFile(t, d+"/a", nil)
	if _, err := os.Stat(d + "/A"); err != nil {
		t.Skip("this disk keeps both")
	}
}

// A declared output that a Linux job never made is missing, although this
// disk finds another one under that name.
func TestAnOutputHasItsExactName(t *testing.T) {
	folds(t)
	for _, c := range [][2]string{{"Report.json", "report.json"}, {"caf\u00e9.json", "cafe\u0301.json"}} {
		work := t.TempDir()
		writeFile(t, work+"/"+c[1], []byte("only one was made"))
		l := contract.Launch{Outputs: map[string]string{c[0]: "", "*.json": ""}}
		l.Variant.Target.OS = "linux"
		if names, err := Collect(work, l); err == nil {
			t.Errorf("made %+q, accepted %+q", c[1], names)
		}
	}
}

// With guests off, a shared folder already here goes on being usable while the
// NAS isn't there.
func TestACachedTreeNeedsNoNAS(t *testing.T) {
	folds(t)
	nas, cache := t.TempDir(), t.TempDir()
	in := contract.SharedInput{Archive: "tar", NAS: "in.tar", UnpackedBytes: 1 << 20}
	packed(t, filepath.Join(nas, in.NAS), []string{"a.txt", "b.txt"})
	b, err := os.ReadFile(filepath.Join(nas, in.NAS))
	if err != nil {
		t.Fatal(err)
	}
	in.SHA256, in.SizeBytes = sha256Hex(b), int64(len(b))
	l := contract.Launch{SharedInputs: map[string]contract.SharedInput{"x": in}}
	s := NewStager(cache, nas, nil, nil)
	if _, err := s.Stage(t.Context(), l, t.TempDir()); err != nil {
		t.Fatal(err)
	}
	_ = os.RemoveAll(filepath.Join(cache, "names")) // as a release before this one left it
	if err := os.Remove(filepath.Join(nas, in.NAS)); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Stage(t.Context(), l, t.TempDir()); err != nil {
		t.Errorf("a cached folder of an ordinary Mac job: %v", err)
	}
}
