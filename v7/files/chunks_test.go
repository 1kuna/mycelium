package files

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"mycelium/v7/contract"
)

func stageInput(t *testing.T, s *Stager, ref contract.FileRef) {
	t.Helper()
	dir := t.TempDir()
	if _, err := s.Stage(t.Context(), contract.Launch{Inputs: contract.FileManifest{"in": ref}}, dir); err != nil {
		t.Fatal(err)
	}
	if got, err := hashFile(filepath.Join(dir, "in")); err != nil || got != ref {
		t.Fatalf("staged %v, %v; want %v", got, err, ref)
	}
}

// A file that differs from a cached one in a few places moves only the
// chunks around those places, from the queue or a peer, also after a worker
// restart, and a damaged cached chunk is fetched instead of used.
func TestDownloadMovesOnlyMissingChunks(t *testing.T) {
	q := newQueueSide(t)
	base := pattern(24 * mib)
	edit := func(b []byte, at int) []byte { return slices.Concat(b[:at], []byte("inserted here"), b[at:]) }
	cache := t.TempDir()
	s := NewStager(cache, "", NewTransfer(q.srv.URL, "secret-token", q.srv.Client()), NewSweeper(0))
	stageInput(t, s, q.storeBytes(t, base))

	// Each edit costs at most the chunk it lands in and the next.
	next := func(tr *transfer, s *Stager, data []byte, edits int64) {
		t.Helper()
		before := tr.moved.now()
		ref := q.storeBytes(t, data)
		stageInput(t, s, ref)
		moved := tr.moved.now()
		wire := moved.Queue + moved.Peer - before.Queue - before.Peer
		if wire <= 0 || wire > edits*2*maxChunk {
			t.Fatalf("moved %d of %d bytes", wire, ref.SizeBytes)
		}
	}
	// A restarted worker reads the lists back, and asks for both gaps at once.
	asked := &cutTransport{base: q.srv.Client().Transport, cut: true}
	tr := NewTransfer(q.srv.URL, "secret-token", &http.Client{Transport: asked}).(*transfer)
	s = NewStager(cache, "", tr, NewSweeper(0))
	second := edit(edit(base, 5*mib), 17*mib)
	next(tr, s, second, 2)
	if len(asked.ranges) != 1 || strings.Count(asked.ranges[0], ",") != 1 {
		t.Fatalf("asked for %v: want both gaps in one request", asked.ranges)
	}

	third := edit(second, 11*mib)
	peerHolding(t, q, "holder", third)
	next(tr, s, third, 1)
	if tr.moved.peer.Load() == 0 {
		t.Fatal("the peer served nothing")
	}

	for _, data := range [][]byte{base, second, third} {
		path := filepath.Join(cache, contract.FileKey(refOf(data)))
		if err := os.Chmod(path, 0o644); err != nil {
			t.Fatal(err)
		}
		f, err := os.OpenFile(path, os.O_WRONLY, 0)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := f.WriteAt([]byte("damaged"), 20*mib); err != nil {
			t.Fatal(err)
		}
		f.Close()
	}
	fourth := edit(third, 2*mib)
	next(tr, s, fourth, 2)

	// A cut download resumes inside a chunk and still reuses the rest.
	cut := &cutTransport{base: q.srv.Client().Transport, after: mib + mib/2}
	tr = NewTransfer(q.srv.URL, "secret-token", &http.Client{Transport: cut}).(*transfer)
	s = NewStager(cache, "", tr, NewSweeper(0))
	fresh := bytes.Clone(base[:3*mib])
	for i := range fresh {
		fresh[i] ^= 0x5a
	}
	fifth := slices.Concat(fresh, fourth)
	next(tr, s, fifth, 3)
	if !cut.cut || len(cut.ranges) < 2 {
		t.Fatalf("ranges %v: want a resumed download", cut.ranges)
	}
}

func TestChunkDownloadKeepsRequestWhileCopyingCachedBytes(t *testing.T) {
	q := newQueueSide(t)
	base := pattern(8 * mib)
	cache := t.TempDir()
	s := NewStager(cache, "", q.t, NewSweeper(0))
	stageInput(t, s, q.storeBytes(t, base))

	synctest.Test(t, func(t *testing.T) {
		// The queue can deliver both missing chunks while the worker is still
		// writing the first cached chunk to its own disk.
		asked := &cutTransport{base: rivalTransport(q.directReads), cut: true}
		tr := newTransfer(q.srv.URL, "secret-token", &http.Client{Transport: asked})
		var delayed bool
		tr.writePart = func(f *os.File, p []byte) (int, error) {
			if !delayed {
				delayed = true
				time.Sleep(2 * recoveryPeriod)
			}
			return f.Write(p)
		}
		stageInput(t, NewStager(cache, "", tr, NewSweeper(0)), q.storeBytes(t,
			slices.Concat(base[:3*mib], []byte("first insertion"), base[3*mib:6*mib], []byte("second insertion"), base[6*mib:])))
		if !delayed {
			t.Fatal("download never reached the delayed write")
		}
		if len(asked.ranges) != 1 || strings.Count(asked.ranges[0], ",") != 1 {
			t.Fatalf("asked for %v: want both gaps in one request", asked.ranges)
		}
	})
}

func TestFileDownloadTimesOnlyNetworkWaits(t *testing.T) {
	for _, tc := range []struct {
		name     string
		interval time.Duration
		bytes    int64
		err      error
	}{
		{"slow progress", recoveryPeriod / 2, 4, nil},
		{"stalled body", 2 * recoveryPeriod, 0, errStalled},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				stream := pacedHub{interval: tc.interval, chunk: 1, count: 4}
				tr := newTransfer("http://queue.example", "", &http.Client{Transport: stream})
				res, done, err := tr.do(t.Context(), &pace{}, http.MethodGet, "/blob", nil, 0, nil)
				if err != nil {
					t.Fatal(err)
				}
				defer done()
				if tc.err == nil {
					time.Sleep(3 * recoveryPeriod)
				}
				n, err := io.Copy(io.Discard, res.Body)
				if n != tc.bytes || err != tc.err {
					t.Fatalf("got %d bytes, error %v; want %d bytes, error %v", n, err, tc.bytes, tc.err)
				}
			})
		})
	}
}

// A file that resembles nothing cached costs its source one stretch of chunk
// list. One that does is listed to the end.
func TestUnlikeFileStopsListing(t *testing.T) {
	q := newQueueSide(t)
	data := pattern(2*listWindow + 8*mib)
	cached, unlike := data[:8*mib], data[8*mib:]
	var lists atomic.Int64
	proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/chunks") {
			lists.Add(1)
		}
		q.srv.Config.Handler.ServeHTTP(w, r)
	}))
	defer proxy.Close()
	s := NewStager(t.TempDir(), "", NewTransfer(proxy.URL, "secret-token", proxy.Client()), NewSweeper(0))
	stageInput(t, s, q.storeBytes(t, cached))
	stageInput(t, s, q.storeBytes(t, unlike))
	if n := lists.Swap(0); n != 1 {
		t.Fatalf("listed %d stretches of a file unlike anything cached", n)
	}
	stageInput(t, s, q.storeBytes(t, data)) // both files, end to end
	if n := lists.Load(); n < 2 {
		t.Fatalf("listed %d stretches of a file that is all cached", n)
	}
}

// A chunk list that names the wrong bytes costs a second, whole download.
// The file's own digest decides what is published.
func TestWrongChunkListFetchesWhole(t *testing.T) {
	q := newQueueSide(t)
	base := pattern(4 * mib)
	other := bytes.Clone(base)
	copy(other[2*mib:], "different")
	have, want := q.storeBytes(t, base), q.storeBytes(t, other)
	proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/chunks") {
			r.URL.Path = strings.Replace(r.URL.Path, want.SHA256, have.SHA256, 1)
		}
		q.srv.Config.Handler.ServeHTTP(w, r)
	}))
	defer proxy.Close()
	tr := NewTransfer(proxy.URL, "secret-token", proxy.Client()).(*transfer)
	s := NewStager(t.TempDir(), "", tr, NewSweeper(0))
	stageInput(t, s, have)
	before := tr.moved.queue.Load()
	stageInput(t, s, want)
	if wire := tr.moved.queue.Load() - before; !carried(wire, want.SizeBytes) {
		t.Fatalf("the second try moved %d of %d bytes", wire, want.SizeBytes)
	}
}

// Text crosses the wire compressed both ways, and a compressed upload that
// is cut resumes from the bytes the queue already decoded.
func TestTextMovesCompressed(t *testing.T) {
	q := newQueueSide(t)
	var log bytes.Buffer
	for i := range 200_000 {
		fmt.Fprintf(&log, "step %d loss %.6f lr 3e-4\n", i, 1/float64(i+1))
	}
	cut := &cutTransport{base: q.srv.Client().Transport, after: 64 << 10}
	tr := NewTransfer(q.srv.URL, "secret-token", &http.Client{Transport: cut}).(*transfer)
	path := filepath.Join(t.TempDir(), "log")
	writeFile(t, path, log.Bytes())
	ref, err := putPath(context.Background(), tr, path)
	if err != nil {
		t.Fatal(err)
	}
	if len(cut.offsets) < 2 || cut.offsets[1] <= cut.after {
		t.Fatalf("PATCH offsets %v: want a resume past the wire bytes sent", cut.offsets)
	}
	if err := tr.Get(context.Background(), ref, path+"2"); err != nil {
		t.Fatal(err)
	}
	if got, err := hashFile(path + "2"); err != nil || got != ref {
		t.Fatalf("downloaded %v, %v", got, err)
	}
	up, down := q.store.index.received.Load(), q.store.index.served.Load()
	if up > ref.SizeBytes/2 || down > ref.SizeBytes/2 || tr.moved.queue.Load() != down {
		t.Fatalf("%d bytes crossed as %d up and %d down; counted %+v", ref.SizeBytes, up, down, tr.moved.now())
	}
}
