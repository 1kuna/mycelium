package author

import (
	"bytes"
	"fmt"
	"io"
	"math/rand/v2"
	"os"
	"path/filepath"
	"testing"

	"mycelium/v7/contract"
	"mycelium/v7/files"
)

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
			if got, err := identifyFile(t.Context(), at); err != nil || got != (fileRef{ref.SHA256, ref.SizeBytes}) {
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
