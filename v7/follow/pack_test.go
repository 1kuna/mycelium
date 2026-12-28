//go:build !windows

package follow

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"strconv"
	"testing"
	"testing/synctest"

	"mycelium/v7/contract"
)

type checkpointWriterFunc func([]byte) (int, error)

func (write checkpointWriterFunc) Write(data []byte) (int, error) { return write(data) }

func TestPackJoinsCompressedWritesOnDiskReadFailure(t *testing.T) {
	procs := runtime.GOMAXPROCS(2)
	defer runtime.GOMAXPROCS(procs)
	f, err := os.Create(filepath.Join(t.TempDir(), "disk"))
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if err := f.Truncate(4 * piece); err != nil {
		t.Fatal(err)
	}
	synctest.Test(t, func(t *testing.T) {
		writing, release := make(chan struct{}), make(chan struct{})
		done := make(chan error, 1)
		header := true
		output := checkpointWriterFunc(func(data []byte) (int, error) {
			if header {
				header = false
				// The frame header is synchronous. The extent's next disk
				// read fails while the first compressed block is in flight.
				return len(data), f.Close()
			}
			close(writing)
			<-release
			return len(data), nil
		})
		go func() { done <- pack(f, saved{}, nil, []span{{0, 4 * piece}}, output) }()
		synctest.Wait()
		select {
		case <-writing:
		default:
			close(release)
			t.Fatal("fixture never reached the compressed block write")
		}
		select {
		case err := <-done:
			close(release)
			t.Fatalf("pack returned %v while its writer was still blocked", err)
		default:
		}
		close(release)
		if err := <-done; !errors.Is(err, os.ErrClosed) {
			t.Fatalf("pack error = %v, want closed disk", err)
		}
	})
}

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
	var save, more bytes.Buffer
	if err := pack(f, about, free, nil, &save); err != nil {
		t.Fatal(err)
	}
	// What changed since comes on top of it, also what is empty now.
	r.Read(want[20<<20 : 21<<20])
	clear(want[40<<20 : 41<<20])
	if _, err := f.WriteAt(want, 0); err != nil {
		t.Fatal(err)
	}
	about.Notes = "/a/m"
	if err := pack(f, about, free, []span{{20 << 20, 1 << 20}, {40 << 20, piece}}, &more); err != nil {
		t.Fatal(err)
	}
	put := func(name string, saves ...[]byte) (got saved, err error) {
		back, err := os.Create(filepath.Join(dir, name))
		if err != nil {
			t.Fatal(err)
		}
		defer back.Close()
		for _, s := range saves {
			if got, err = unpack(bytes.NewReader(s), back); err != nil {
				break
			}
		}
		return got, err
	}
	if got, err := put("back", save.Bytes(), more.Bytes()); err != nil || !reflect.DeepEqual(got, about) {
		t.Fatalf("%+v, %v", got, err)
	}
	if b, _ := os.ReadFile(dir + "/back"); !bytes.Equal(b, want) {
		t.Error("the disk is not the same")
	}
	for _, n := range []int{0, 10, save.Len() / 2, save.Len() - 5} {
		if _, err := put("cut", save.Bytes()[:n]); err == nil {
			t.Errorf("a save of %d of %d bytes was taken for whole", n, save.Len())
		}
	}
}

// What a job printed is shown once, wherever it was when its machine was lost:
// before a copy, or after one of which the queue got only some of the output.
func TestOutputIsShownOnceAcrossMachines(t *testing.T) {
	r := rand.New(rand.NewSource(2))
	var want []byte
	for i := range 3000 {
		want = append(want, fmt.Sprintf("line %d\n", i)...)
	}
	out, notes := os.Stdout, os.Stderr
	defer func() { os.Stdout, os.Stderr = out, notes }()
	for range 40 {
		var got []byte // what the queue has
		from, shown, save := 0, int64(0), ""
		// lost adds what the queue has of a run's output when its machine goes.
		// '#' stands for what Mycelium says, '@' for a job that started over.
		lost := func(b []byte, began int, own string, saved bool) {
			got = append(got, b...)
			pieces, _ := os.ReadFile(own)
			apart, err := contract.ApartBefore(pieces, int64(min(began, len(b))), int64(len(b)))
			if err != nil {
				t.Fatal(err)
			}
			if shown += int64(len(b)); !saved {
				shown -= apart
			}
		}
		for run := 0; from < len(want) || save != ""; run++ {
			if run > 60 {
				t.Fatal("it never ends")
			}
			seen, err := os.Create(filepath.Join(t.TempDir(), "stdout"))
			if err != nil {
				t.Fatal(err)
			}
			os.Stdout, os.Stderr = seen, seen
			if save != "" && r.Intn(4) == 0 {
				lost([]byte("###"), 3, "", false)
			}
			first := bytes.Repeat([]byte("#"), r.Intn(30)) // what its environment took
			o, has := &outputs{log: filepath.Join(t.TempDir(), "sent"), own: filepath.Join(t.TempDir(), "apart"), tail: filepath.Join(t.TempDir(), "tail"), sent: int64(len(first))}, 0
			if err := o.hold(filepath.Join(t.TempDir(), "held")); err != nil {
				t.Fatal(err)
			}
			if save != "" {
				m, err := savedFiles(save)
				if err != nil {
					t.Fatal(err)
				}
				m.Shown = shown
				b, _ := json.Marshal(marker{Myce: m})
				if err := errors.Join(os.WriteFile(filepath.Join(save, contract.CheckpointMarker), b, 0o600), o.catchUp(save)); err != nil {
					t.Fatal(err)
				}
				if r.Intn(6) == 0 { // its save can't be used
					err := errors.Join(o.anew(), o.all(), o.write(1, []byte("@@@@@@@@")))
					b, err2 := os.ReadFile(seen.Name())
					if err := errors.Join(err, err2); err != nil {
						t.Fatal(err)
					}
					lost(append(first, b[:r.Intn(len(b)+1)]...), len(first), o.own, false)
					continue
				}
			}
			at, new := from, save
			for range r.Intn(4) { // copies the queue takes
				for range r.Intn(20) {
					n := min(1+r.Intn(400), len(want)-at)
					if err := o.write(1+r.Intn(1), want[at:at+n]); err != nil {
						t.Fatal(err)
					}
					at += n
				}
				if r.Intn(3) == 0 {
					if err := o.write(noted, []byte("#####")); err != nil {
						t.Fatal(err)
					}
				}
				dir := t.TempDir()
				files := contract.FileManifest{contract.ProgramPart(1, 0): {}}
				mark := o.at()
				if give := o.upTo(mark); give != nil {
					f, err := os.Create(filepath.Join(dir, "output"))
					if err := errors.Join(err, os.Mkdir(filepath.Join(dir, "generation-1"), 0o700), give(f), f.Close(),
						os.Rename(f.Name(), filepath.Join(dir, contract.ProgramOutput(1)))); err != nil {
						t.Fatal(err)
					}
					files[contract.ProgramOutput(1)] = contract.FileRef{}
				}
				b, _ := json.Marshal(marker{Myce: save1(files)})
				if err := os.WriteFile(filepath.Join(dir, contract.CheckpointMarker), b, 0o600); err != nil {
					t.Fatal(err)
				}
				new, from, shown = dir, at, 0
				b, _ = os.ReadFile(seen.Name())
				has = max(has, r.Intn(len(b)+1)) // the queue is behind
				if err := errors.Join(o.show(mark), os.WriteFile(o.log, []byte(strconv.Itoa(len(first)+has)), 0o600), o.tidy()); err != nil {
					t.Fatal(err)
				}
			}
			if from == len(want) && r.Intn(2) == 0 {
				if err := o.all(); err != nil {
					t.Fatal(err)
				}
				b, _ := os.ReadFile(seen.Name())
				got = append(got, b...)
				break
			}
			if at == len(want) && r.Intn(2) == 0 { // its machine goes before the result is in
				if err := o.over(); err != nil {
					t.Fatal(err)
				}
			}
			b, _ := os.ReadFile(seen.Name())
			seen.Close()
			if n, err := os.ReadFile(o.tail); err == nil { // nobody was shown the rest
				tail, _ := strconv.Atoi(string(n))
				b = b[:tail-len(first)]
			}
			had := has + r.Intn(len(b)-has+1) // the machine is lost with some of it not sent
			lost(append(first, b[:had]...), len(first), o.own, new != save)
			save = new
		}
		got = bytes.ReplaceAll(bytes.ReplaceAll(got, []byte("#"), nil), []byte("@"), nil)
		if !bytes.Equal(got, want) {
			t.Fatalf("shown %d bytes of %d", len(got), len(want))
		}
	}
}

func save1(files contract.FileManifest) save { return save{Generation: 1, Files: files} }

func TestOutputBufferAfterFailedWake(t *testing.T) {
	dir := t.TempDir()
	stream, err := os.Create(filepath.Join(dir, "stdout"))
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Close()
	stdout := os.Stdout
	os.Stdout = stream
	defer func() { os.Stdout = stdout }()

	var o outputs
	at := filepath.Join(dir, "held")
	if err := o.hold(at); err != nil {
		t.Fatal(err)
	}
	// Catch-up output was already streamed when the guest failed to wake.
	if err := o.write(1, []byte("a")); err != nil {
		t.Fatal(err)
	}
	if err := o.show(o.at()); err != nil {
		t.Fatal(err)
	}
	if err := o.all(); err != nil {
		t.Fatal(err)
	}

	// The fresh guest uses another buffer in the same attempt.
	if err := o.hold(at); err != nil {
		t.Fatal(err)
	}
	defer o.all()
	if err := o.write(1, []byte("fresh")); err != nil {
		t.Fatal(err)
	}
	var checkpoint bytes.Buffer
	if err := o.upTo(o.at())(&checkpoint); err != nil {
		t.Fatalf("copying the fresh guest's output: %v", err)
	}
	if want := append(binary.LittleEndian.AppendUint64(nil, 1), "fresh"...); !bytes.Equal(checkpoint.Bytes(), want) {
		t.Fatalf("checkpoint output = %q, want %q", checkpoint.Bytes(), want)
	}
}
