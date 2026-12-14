package files

import (
	"bytes"
	"context"
	"encoding/binary"
	"math/rand/v2"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"testing"

	"mycelium/v7/contract"
)

func cut(data []byte) recipe {
	var rec recipe
	c := newChunker(func(ch chunk) error { rec = append(rec, ch); return nil })
	c.Write(data)
	c.Close()
	return rec
}

func noise(seed uint64, n int) []byte {
	r := rand.New(rand.NewPCG(seed, seed))
	b := make([]byte, n+8)
	for i := 0; i < n; i += 8 {
		binary.LittleEndian.PutUint64(b[i:], r.Uint64())
	}
	return b[:n]
}

// edit changes about frac of data in edits places: overwrites, insertions
// and deletions, as rewritten tensors in a checkpoint or a sibling variant.
func edit(data []byte, frac float64, edits int) []byte {
	r := rand.New(rand.NewPCG(7, 7))
	out := bytes.Clone(data)
	span := int(float64(len(data)) * frac / float64(edits))
	for i := range edits {
		at := r.IntN(len(out) - span)
		switch i % 3 {
		case 0:
			copy(out[at:], noise(uint64(i), span))
		case 1:
			out = append(out[:at], append(noise(uint64(i), span), out[at:]...)...)
		default:
			out = append(out[:at], out[at+span:]...)
		}
	}
	return out
}

// Cuts depend on content only: the same bytes cut the same way however
// they are written, sizes stay within bounds, and an insertion moves only
// the chunks around it.
func TestChunkerIsContentDefined(t *testing.T) {
	data := noise(1, 32<<20)
	rec := cut(data)
	var pieces recipe
	c := newChunker(func(ch chunk) error { pieces = append(pieces, ch); return nil })
	for b := data; len(b) > 0; {
		n := min(len(b), 1+len(b)%9973)
		c.Write(b[:n])
		b = b[n:]
	}
	c.Close()
	if len(rec) != len(pieces) {
		t.Fatal("cuts depend on how the bytes were written")
	}
	var total int64
	for i, ch := range rec {
		if ch != pieces[i] {
			t.Fatal("cuts depend on how the bytes were written")
		}
		if ch.size > maxChunk || i < len(rec)-1 && ch.size <= minChunk {
			t.Fatalf("chunk %d has %d bytes", i, ch.size)
		}
		total += int64(ch.size)
	}
	if total != int64(len(data)) || len(rec) < 16 || len(rec) > 64 {
		t.Fatalf("%d chunks for 32 MiB", len(rec))
	}
	shifted := cut(append([]byte("inserted at the front"), data...))
	have := map[chunk]bool{}
	for _, ch := range rec {
		have[ch] = true
	}
	same := 0
	for _, ch := range shifted {
		if have[ch] {
			same++
		}
	}
	if same < len(rec)-2 {
		t.Fatalf("an insertion changed %d of %d chunks", len(rec)-same, len(rec))
	}
}

// A file that changed about 5% moves about 5% of its bytes when the cache
// holds the earlier version, and verifies by its whole digest. Each edited
// region also costs up to about four average chunks: the partial chunks at
// its edges and those cut before the chunker realigns with the old cuts.
// That is a fixed cost per edit, small against a large checkpoint (1 GiB
// with the same edits moves 4.6%). MYCE_CHUNK_TEST_MIB sets the size.
func TestChangedFileMovesOnlyChangedChunks(t *testing.T) {
	q := newQueueSide(t)
	size := 256
	if v, err := strconv.Atoi(os.Getenv("MYCE_CHUNK_TEST_MIB")); err == nil && v > 0 {
		size = v
	}
	v1 := noise(2, size<<20)
	v2 := edit(v1, 0.05, 5)
	ref1, ref2 := refOf(v1), refOf(v2)
	for _, data := range [][]byte{v1, v2} {
		if _, err := putBytes(t, q, data); err != nil {
			t.Fatal(err)
		}
	}
	cache := t.TempDir()
	tr := q.t.(*transfer)
	tr.chunks = newChunkIndex(cache)
	// The earlier version arrives whole and enters the cache.
	if err := tr.Get(context.Background(), ref1, filepath.Join(cache, contract.FileKey(ref1))); err != nil {
		t.Fatal(err)
	}
	if moved := tr.moved.queue.Load(); moved != ref1.SizeBytes {
		t.Fatalf("first fetch moved %d", moved)
	}
	tr.moved.queue.Store(0)
	served := q.store.index.served.Load()

	dest := filepath.Join(cache, contract.FileKey(ref2))
	if err := tr.Get(context.Background(), ref2, dest); err != nil {
		t.Fatal(err)
	}
	if got, _ := os.ReadFile(dest); !bytes.Equal(got, v2) {
		t.Fatal("wrong bytes")
	}
	wire := tr.moved.queue.Load()
	frac := float64(wire) / float64(ref2.SizeBytes)
	t.Logf("changed ~5%%: moved %d of %d bytes (%.1f%%), reused %d; queue store sent %d", wire, ref2.SizeBytes, 100*frac,
		tr.moved.reused.Load(), q.store.index.served.Load()-served)
	if limit := int64(0.05*float64(len(v1))) + 5*4*avgChunk; wire > limit || tr.moved.reused.Load()+wire != ref2.SizeBytes {
		t.Fatalf("moved %.1f%% of a file that changed 5%% in 5 places", 100*frac)
	}
}

// Cached chunks that no longer match (a damaged cache file) are fetched
// instead, and the file still verifies.
func TestDamagedCachedChunkIsFetched(t *testing.T) {
	q := newQueueSide(t)
	v1 := noise(3, 16<<20)
	v2 := edit(v1, 0.05, 3)
	ref1, ref2 := refOf(v1), refOf(v2)
	putBytes(t, q, v1)
	putBytes(t, q, v2)
	cache := t.TempDir()
	tr := q.t.(*transfer)
	tr.chunks = newChunkIndex(cache)
	old := filepath.Join(cache, contract.FileKey(ref1))
	if err := tr.Get(context.Background(), ref1, old); err != nil {
		t.Fatal(err)
	}
	damaged := bytes.Clone(v1)
	for i := 0; i < len(damaged); i += 1 << 20 {
		damaged[i] ^= 0xff
	}
	os.Chmod(old, 0o644)
	writeFile(t, old, damaged)
	dest := filepath.Join(t.TempDir(), "v2")
	if err := tr.Get(context.Background(), ref2, dest); err != nil {
		t.Fatal(err)
	}
	if got, _ := os.ReadFile(dest); !bytes.Equal(got, v2) {
		t.Fatal("wrong bytes")
	}
}

// A fresh process finds the recipes its cache kept, and forgets those whose
// file the sweep removed.
func TestChunkIndexRebuildsFromDisk(t *testing.T) {
	root := t.TempDir()
	data := noise(4, 12<<20)
	ref := refOf(data)
	writeFile(t, filepath.Join(root, contract.FileKey(ref)), data)
	if err := newChunkIndex(root).save(ref.SHA256, cut(data)); err != nil {
		t.Fatal(err)
	}
	gone := refOf([]byte("gone"))
	newChunkIndex(root).save(gone.SHA256, cut(noise(5, 8<<20)))
	x := newChunkIndex(root)
	if !x.has(cut(data)) {
		t.Fatal("rebuilt index lacks the cached file's chunks")
	}
	if _, err := os.Stat(x.recipeFile(gone.SHA256)); !os.IsNotExist(err) {
		t.Fatal("recipe of a removed file was kept")
	}
	if b, ok := x.read(cut(data)[1]); !ok || len(b) == 0 {
		t.Fatal("cached chunk not readable")
	}
}

// Peers and the queue serve the same recipe the receiver would cut, and
// keep it for the next request.
func TestHoldersServeTheSameRecipe(t *testing.T) {
	q := newQueueSide(t)
	data := noise(6, 12<<20)
	ref := refOf(data)
	putBytes(t, q, data)
	cache := t.TempDir()
	writeFile(t, filepath.Join(cache, contract.FileKey(ref)), data)
	p, err := ServePeers(cache, "secret-token", &meter{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { p.Close() })
	tr := q.t.(*transfer)
	want := cut(data)
	peer := source{base: "https://127.0.0.1:" + strconv.Itoa(p.Endpoint().Port), hc: tr.pinned(p.Endpoint().Pin), peer: &contract.FileHolder{}}
	for _, src := range []source{tr.queue(), peer, tr.queue(), peer} {
		got := tr.askRecipe(context.Background(), src, ref)
		if len(got) != len(want) {
			t.Fatalf("recipe from %s: %d chunks, want %d", src.base, len(got), len(want))
		}
		for i := range got {
			if got[i] != want[i] {
				t.Fatalf("recipe from %s differs at %d", src.base, i)
			}
		}
	}
	if _, err := os.Stat(q.store.recipePath(ref.SHA256)); err != nil {
		t.Fatal("the queue did not keep the recipe")
	}
}

// The queue cuts a recipe only while it verifies an upload: a blob stored
// any other way is never read again to cut one.
func TestQueueNeverCutsARecipe(t *testing.T) {
	q := newQueueSide(t)
	data := noise(8, 8<<20)
	ref := refOf(data)
	if err := q.store.Put(context.Background(), bytes.NewReader(data), ref); err != nil {
		t.Fatal(err)
	}
	if got := q.t.(*transfer).askRecipe(context.Background(), q.t.(*transfer).queue(), ref); got != nil {
		t.Fatal("the queue cut a recipe")
	}
	if _, err := os.Stat(q.store.recipePath(ref.SHA256)); !os.IsNotExist(err) {
		t.Fatal("the queue cut a recipe")
	}
}

// The queue cuts an upload's recipe while it verifies the bytes, across a
// cut connection and resume, exactly as one read of the file would.
func TestUploadRecipeSurvivesResume(t *testing.T) {
	q := newQueueSide(t)
	data := noise(12, 20<<20)
	ref := refOf(data)
	cutter := &cutTransport{base: q.srv.Client().Transport}
	tr := NewTransfer(q.srv.URL, "secret-token", &http.Client{Transport: cutter})
	path := filepath.Join(t.TempDir(), "up")
	writeFile(t, path, data)
	if _, err := putPath(context.Background(), tr, path); err != nil {
		t.Fatal(err)
	}
	if len(cutter.offsets) < 2 || cutter.offsets[1] == 0 {
		t.Fatalf("upload did not resume mid-file: %v", cutter.offsets)
	}
	raw, err := os.ReadFile(q.store.recipePath(ref.SHA256))
	if err != nil {
		t.Fatal(err)
	}
	got, ok := parseRecipe(raw, ref.SizeBytes)
	want := cut(data)
	if !ok || len(got) != len(want) {
		t.Fatalf("recipe: ok %v, %d chunks, want %d", ok, len(got), len(want))
	}
	for i := range got {
		if got[i] != want[i] {
			t.Fatalf("chunk %d differs after resume", i)
		}
	}
}

// A peer whose cached file no longer matches its name serves no recipe.
func TestPeerRecipeNeedsTheWholeDigest(t *testing.T) {
	q := newQueueSide(t)
	data := noise(13, 9<<20)
	ref := refOf(data)
	cache := t.TempDir()
	bad := bytes.Clone(data)
	bad[len(bad)-1] ^= 1
	writeFile(t, filepath.Join(cache, contract.FileKey(ref)), bad)
	p, err := ServePeers(cache, "secret-token", &meter{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { p.Close() })
	tr := q.t.(*transfer)
	peer := source{base: "https://127.0.0.1:" + strconv.Itoa(p.Endpoint().Port), hc: tr.pinned(p.Endpoint().Pin), peer: &contract.FileHolder{}}
	if tr.askRecipe(context.Background(), peer, ref) != nil {
		t.Fatal("a recipe was served for bytes that do not match")
	}
	if _, err := os.Stat(filepath.Join(cache, "recipes", ref.SHA256)); !os.IsNotExist(err) {
		t.Fatal("an unverified recipe was kept")
	}
}
