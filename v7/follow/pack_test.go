//go:build !windows

package follow

import (
	"bytes"
	"math/rand"
	"os"
	"path/filepath"
	"reflect"
	"testing"
)

// A save makes the same disk again, but for what its file system didn't use,
// and one that was cut short is never taken for whole.
func TestASaveIsWholeOrRefused(t *testing.T) {
	dir := t.TempDir()
	f, err := os.Create(dir + "/disk")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	const size = 64 << 20
	want := make([]byte, size)
	r := rand.New(rand.NewSource(1))
	r.Read(want[3<<20 : 5<<20])
	r.Read(want[40<<20 : 40<<20+100])
	r.Read(want[size-5000:])
	if _, err := f.Write(want); err != nil {
		t.Fatal(err)
	}
	free := []span{{4 << 20, 1 << 20}}
	clear(want[4<<20 : 5<<20])
	about := saved{Donor: "d", UID: 7, Groups: []int{1, 2}, Host: "h", Seen: []string{"/a", "/b"}, Notes: "/a/n"}
	var save bytes.Buffer
	if err := pack(f, about, free, &save); err != nil {
		t.Fatal(err)
	}
	back := filepath.Join(dir, "back")
	got, err := unpack(bytes.NewReader(save.Bytes()), back)
	if err != nil || !reflect.DeepEqual(got, about) {
		t.Fatalf("%+v, %v", got, err)
	}
	if b, _ := os.ReadFile(back); !bytes.Equal(b, want) {
		t.Error("the disk is not the same")
	}
	for _, n := range []int{0, 10, save.Len() / 2, save.Len() - 5} {
		if _, err := unpack(bytes.NewReader(save.Bytes()[:n]), filepath.Join(t.TempDir(), "cut")); err == nil {
			t.Errorf("a save of %d of %d bytes was taken for whole", n, save.Len())
		}
	}
}
