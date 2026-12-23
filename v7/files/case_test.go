package files

import (
	"archive/tar"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"mycelium/v7/contract"
)

// Two files that this disk would merge send a guest's job to a machine that
// keeps both, however they get here.
func TestNamesThatWouldBecomeOneFile(t *testing.T) {
	for _, c := range []struct {
		names []string
		ok    bool
	}{
		{[]string{"src/a", "src/b", "src/a", "src"}, true},
		{[]string{"src/Makefile", "src/makefile"}, false},
		{[]string{"Src/a", "src/b"}, false},
		{[]string{"caf\u00e9", "cafe\u0301"}, false},
	} {
		err := newOneCase("host", contract.CauseGuestUnsuited).add(c.names...)
		cause, typed := CauseOf(err)
		if (err == nil) != c.ok || err != nil && (!typed || cause.Code != contract.CauseGuestUnsuited || cause.Reason == "") {
			t.Errorf("%q: %v", c.names, err)
		}
	}
	at := filepath.Join(t.TempDir(), "source.tar")
	f, err := os.Create(at)
	if err != nil {
		t.Fatal(err)
	}
	w := tar.NewWriter(f)
	for _, n := range []string{"Data.txt", "data.txt"} {
		if err := w.WriteHeader(&tar.Header{Name: n, Typeflag: tar.TypeReg, Mode: 0o644}); err != nil {
			t.Fatal(err)
		}
	}
	if err := errors.Join(w.Close(), f.Close()); err != nil {
		t.Fatal(err)
	}
	if newOneCase("host", contract.CauseGuestUnsuited).archive(at, false) == nil {
		t.Error("an archive's two files would become one")
	}
	if err := (*oneCase)(nil).add("a", "A"); err != nil {
		t.Error(err)
	}
}
