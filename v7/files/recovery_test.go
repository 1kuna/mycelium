package files

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"testing"
	"time"

	"mycelium/v7/contract"
)

func fakeMountedStore(t *testing.T, legacy string, flush func(context.Context) error) *Store {
	t.Helper()
	mount := t.TempDir()
	root := filepath.Join(mount, "store")
	if _, err := OpenStore(root, 0); err != nil {
		t.Fatal(err)
	}
	s, err := OpenStore(root, 0, WithStoreLocation(legacy, mount), WithDurableSync(flush))
	if err != nil {
		t.Fatal(err)
	}
	s.checkMount = func(*os.Root, bool) error { return nil }
	return s
}

func TestMigrationKeepsSourceIfPublishedNameIsLost(t *testing.T) {
	ctx := context.Background()
	data := []byte("an accepted result must survive a lost rename")
	ref := refOf(data)
	for _, existing := range []string{"new copy", "seed", "final name"} {
		t.Run(existing, func(t *testing.T) {
			old, err := OpenStore(t.TempDir(), 0)
			if err != nil {
				t.Fatal(err)
			}
			if err := old.Put(ctx, bytes.NewReader(data), ref); err != nil {
				t.Fatal(err)
			}
			source := blobPath(old.root, ref.SHA256)
			var final string
			loseRename := true
			s := fakeMountedStore(t, old.root, func(context.Context) error {
				if _, err := os.Stat(source); err != nil {
					t.Fatalf("source removed before server sync: %v", err)
				}
				if loseRename {
					return os.Remove(final)
				}
				return nil
			})
			final = blobPath(s.root, ref.SHA256)
			preload := final
			if existing == "seed" {
				preload = filepath.Join(s.root, "seed", ref.SHA256[:2], ref.SHA256)
			}
			if existing != "new copy" {
				if err := os.MkdirAll(filepath.Dir(preload), 0o700); err != nil {
					t.Fatal(err)
				}
				writeFile(t, preload, data)
			}
			if err := s.Migrate(ctx, nil, nil); !errors.Is(err, ErrIntegrity) {
				t.Fatalf("lost rename: %v", err)
			}
			wantBlob(t, s, ref, data)
			if _, err := os.Stat(source); err != nil {
				t.Fatalf("lost source: %v", err)
			}
			loseRename = false
			var moved Migration
			if err := s.Migrate(ctx, nil, func(p Migration) { moved = p }); err != nil {
				t.Fatal(err)
			}
			if moved != (Migration{Files: 1, Bytes: int64(len(data))}) {
				t.Fatalf("migration accounting: %+v", moved)
			}
			if _, err := os.Stat(source); !missing(err) {
				t.Fatalf("source after confirmed resume: %v", err)
			}
			wantBlob(t, s, ref, data)
		})
	}
}

func wantBlob(t *testing.T, s *Store, ref contract.FileRef, want []byte) {
	t.Helper()
	f, err := s.Open(context.Background(), ref)
	if err != nil {
		t.Fatal(err)
	}
	got, err := io.ReadAll(f)
	if err := errors.Join(err, f.Close()); err != nil || !bytes.Equal(got, want) {
		t.Fatalf("read %q, want %q: %v", got, want, err)
	}
}

func uploadPatch(h http.Handler, ref contract.FileRef, offset int, body io.Reader) *httptest.ResponseRecorder {
	req := httptest.NewRequest(http.MethodPatch, uploadsPath+ref.SHA256, body)
	req.Header.Set("Tus-Resumable", tusVersion)
	req.Header.Set("Upload-Offset", strconv.Itoa(offset))
	req.Header.Set("Content-Type", tusContent)
	res := httptest.NewRecorder()
	h.ServeHTTP(res, req)
	return res
}

func prepareUpload(t *testing.T, s *Store, ref contract.FileRef, prefix []byte) {
	t.Helper()
	h := s.Handler()
	req := httptest.NewRequest(http.MethodPost, uploadsPath, nil)
	req.Header.Set("Tus-Resumable", tusVersion)
	req.Header.Set("Upload-Length", strconv.FormatInt(ref.SizeBytes, 10))
	req.Header.Set("Upload-Metadata", "sha256 "+base64.StdEncoding.EncodeToString([]byte(ref.SHA256)))
	res := httptest.NewRecorder()
	h.ServeHTTP(res, req)
	if res.Code != http.StatusCreated {
		t.Fatalf("create session: %d %s", res.Code, res.Body)
	}
	if len(prefix) != 0 {
		res := uploadPatch(h, ref, 0, bytes.NewReader(prefix))
		if res.Code != http.StatusNoContent {
			t.Fatalf("save prefix: %d %s", res.Code, res.Body)
		}
	}
}

func TestCorruptUploadResumeResetsOffsetWithoutPublishing(t *testing.T) {
	data := []byte("the accepted prefix must match the saved digest state")
	ref := refOf(data)
	for _, bad := range []string{"short", "same size"} {
		t.Run(bad, func(t *testing.T) {
			s, err := OpenStore(t.TempDir(), 0)
			if err != nil {
				t.Fatal(err)
			}
			const offset = 19
			prepareUpload(t, s, ref, data[:offset])
			if bad == "short" {
				if err := os.Truncate(s.uploadPath(ref.SHA256), offset-1); err != nil {
					t.Fatal(err)
				}
			} else {
				writeFile(t, s.uploadPath(ref.SHA256), make([]byte, offset))
			}
			h := s.Handler()
			if res := uploadPatch(h, ref, offset, bytes.NewReader(data[offset:])); res.Code != http.StatusConflict {
				t.Fatalf("corrupt prefix accepted: %d %s", res.Code, res.Body)
			}
			if ok, err := s.Stat(context.Background(), ref); ok || err != nil {
				t.Fatalf("corrupt blob visible: %t, %v", ok, err)
			}
			st, err := s.lookupUpload(ref.SHA256)
			if err != nil || st.Offset != 0 {
				t.Fatalf("reset offset: %+v %v", st, err)
			}
			if res := uploadPatch(h, ref, 0, bytes.NewReader(data)); res.Code != http.StatusNoContent {
				t.Fatalf("retransmit: %d %s", res.Code, res.Body)
			}
			wantBlob(t, s, ref, data)
		})
	}
}

func TestReadOnlyTransitionAndPinnedWrite(t *testing.T) {
	ctx := context.Background()
	s := fakeMountedStore(t, "", func(context.Context) error { return nil })
	data := []byte("a mount outage must not redirect writes")
	ref := refOf(data)
	prepareUpload(t, s, ref, data[:2])
	checks := 0
	s.checkMount = func(_ *os.Root, write bool) error {
		if write {
			checks++
			return unavailable()
		}
		return nil
	}
	if res := uploadPatch(s.Handler(), ref, 2, bytes.NewReader(data[2:])); res.Code != http.StatusServiceUnavailable || checks != 1 {
		t.Fatalf("read-only write: checks=%d response=%d %s", checks, res.Code, res.Body)
	}
	st, err := s.lookupUpload(ref.SHA256)
	if err != nil || st.Offset != 2 {
		t.Fatalf("read-only HEAD: %+v %v", st, err)
	}
	if runtime.GOOS == "windows" {
		return // Windows pins the directory by preventing its rename.
	}
	s.checkMount = func(*os.Root, bool) error { return nil }
	root, err := s.pin(true)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	if err := os.Rename(s.root, s.root+"-detached"); err != nil {
		t.Fatal(err)
	}
	if _, err := OpenStore(s.root, 0); err != nil {
		t.Fatal(err)
	}
	if _, err := s.appendUpload(ctx, root, st, bytes.NewReader(data[2:])); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(s.uploadPath(ref.SHA256)); !missing(err) {
		t.Fatalf("upload redirected to the new directory: %v", err)
	}
}

func TestInterruptedExpiredUploadHandOff(t *testing.T) {
	ctx := context.Background()
	data := []byte("a digest uploaded again after expiry")
	ref := refOf(data)
	var final string
	entered := make(chan struct{})
	release := make(chan struct{})
	crash := errors.New("server unavailable during publication")
	fail := false
	s := fakeMountedStore(t, "", func(context.Context) error {
		if fail {
			if _, err := os.Stat(final); err == nil {
				close(entered)
				<-release
				return crash
			}
		}
		return nil
	})
	final = blobPath(s.root, ref.SHA256)
	if err := s.Put(ctx, bytes.NewReader(data), ref); err != nil {
		t.Fatal(err)
	}
	if err := s.Remove(ctx, ref); err != nil {
		t.Fatal(err)
	}
	prepareUpload(t, s, ref, nil)
	fail = true
	h := s.Handler()
	patch := make(chan *httptest.ResponseRecorder, 1)
	go func() { patch <- uploadPatch(h, ref, 0, bytes.NewReader(data)) }()
	select {
	case <-entered:
	case res := <-patch:
		t.Fatalf("upload skipped the publication barrier: %d %s", res.Code, res.Body)
	}
	// Even an expiry pass that considers the session old must leave it to
	// its current writer while the renamed bytes are being confirmed.
	err := s.expireUploads(time.Now().Add(time.Hour))
	close(release)
	if res := <-patch; res.Code != http.StatusServiceUnavailable || err != nil {
		t.Fatalf("interrupted upload: %d %s, expiry: %v", res.Code, res.Body, err)
	}
	if expired, err := s.Expired(ctx, ref); !expired || err != nil {
		t.Fatalf("interrupted upload cleared the tombstone: %t %v", expired, err)
	}
	fail = false
	if res := uploadPatch(h, ref, len(data), http.NoBody); res.Code != http.StatusNoContent {
		t.Fatalf("finish after rename: %d %s", res.Code, res.Body)
	}
	wantBlob(t, s, ref, data)
}

func TestAdmissionRefusesUnreadableReservation(t *testing.T) {
	s, err := OpenStore(t.TempDir(), 1)
	if err != nil {
		t.Fatal(err)
	}
	ref := refOf([]byte("an active reservation"))
	writeFile(t, s.statePath(ref.SHA256), []byte("{"))
	if _, _, err := s.admit(1); err == nil {
		t.Fatal("admitted bytes after losing the reservation scan")
	}
}

// An installed store can already have this layout when the fix is deployed.
func TestResumeOldUploadWithFinalNameAndTombstone(t *testing.T) {
	ctx := context.Background()
	s, err := OpenStore(t.TempDir(), 0)
	if err != nil {
		t.Fatal(err)
	}
	data := []byte("the interrupted replacement is already at its final name")
	ref := refOf(data)
	if err := s.Put(ctx, bytes.NewReader(data), ref); err != nil {
		t.Fatal(err)
	}
	if err := s.Remove(ctx, ref); err != nil {
		t.Fatal(err)
	}
	prepareUpload(t, s, ref, nil)
	// Model the old publisher's interruption between rename and removal of
	// the tombstone and session state.
	h := sha256.New()
	h.Write(data)
	sum, err := h.(encoding.BinaryMarshaler).MarshalBinary()
	if err != nil {
		t.Fatal(err)
	}
	state, err := json.Marshal(uploadState{SHA256: ref.SHA256, Size: ref.SizeBytes, Offset: ref.SizeBytes, Sum: sum})
	if err != nil {
		t.Fatal(err)
	}
	writeFile(t, s.statePath(ref.SHA256), state)
	writeFile(t, s.uploadPath(ref.SHA256), data)
	if err := os.Rename(s.uploadPath(ref.SHA256), blobPath(s.root, ref.SHA256)); err != nil {
		t.Fatal(err)
	}
	if res := uploadPatch(s.Handler(), ref, len(data), http.NoBody); res.Code != http.StatusNoContent {
		t.Fatalf("recovery PATCH: %d %s", res.Code, res.Body)
	}
	wantBlob(t, s, ref, data)
}

func TestMountedStoreCleansAbandonedTempsAfterReconnect(t *testing.T) {
	ctx := context.Background()
	s := fakeMountedStore(t, "", func(context.Context) error { return nil })
	sha := refOf([]byte("temp cleanup")).SHA256
	shard := filepath.Join(s.root, "blobs", sha[:2])
	if err := os.MkdirAll(shard, 0o700); err != nil {
		t.Fatal(err)
	}
	orphaned := []string{
		filepath.Join(s.root, "tmp", "upload-abandoned"),
		filepath.Join(s.root, "uploads", ".myce-test.tmp"),
		filepath.Join(shard, ".myce-tombstone.tmp"),
	}
	for _, path := range orphaned {
		writeFile(t, path, []byte("unpublished"))
	}
	offline := true
	s.checkMount = func(*os.Root, bool) error {
		if offline {
			return unavailable()
		}
		return nil
	}
	data := []byte("first upload after the share returns")
	ref := refOf(data)
	if err := s.Put(ctx, bytes.NewReader(data), ref); err == nil {
		t.Fatal("write succeeded while offline")
	}
	offline = false
	if err := s.Put(ctx, bytes.NewReader(data), ref); err != nil {
		t.Fatal(err)
	}
	for _, path := range orphaned {
		if _, err := os.Stat(path); !missing(err) {
			t.Fatalf("orphan still present: %v", err)
		}
	}
	wantBlob(t, s, ref, data)
}

func TestMigrationPauseFencesRequestDrivenUpload(t *testing.T) {
	data := []byte("source upload protected by the pause")
	ref := refOf(data)
	old, err := OpenStore(t.TempDir(), 0)
	if err != nil {
		t.Fatal(err)
	}
	prepareUpload(t, old, ref, data[:6])
	s, err := OpenStore(t.TempDir(), 0, WithStoreLocation(old.root, ""), WithMigrationPause(func() bool { return true }))
	if err != nil {
		t.Fatal(err)
	}
	if res := uploadPatch(s.Handler(), ref, 6, bytes.NewReader(data[6:])); res.Code != http.StatusServiceUnavailable {
		t.Fatalf("request bypassed pause: %d %s", res.Code, res.Body)
	}
	got, err := os.ReadFile(old.uploadPath(ref.SHA256))
	if err != nil || !bytes.Equal(got, data[:6]) {
		t.Fatalf("legacy bytes changed: %q %v", got, err)
	}
}

func TestUploadHeadRechecksPrimaryAfterLegacyMiss(t *testing.T) {
	old, err := OpenStore(t.TempDir(), 0)
	if err != nil {
		t.Fatal(err)
	}
	s := fakeMountedStore(t, old.root, func(context.Context) error { return nil })
	ref := refOf([]byte("an upload moving while HEAD runs"))
	st := uploadState{SHA256: ref.SHA256, Size: ref.SizeBytes, Offset: 1}
	checks := 0
	s.checkMount = func(root *os.Root, write bool) error {
		checks++
		if checks == 2 {
			return writeUpload(root, st)
		}
		return nil
	}
	req := httptest.NewRequest(http.MethodHead, uploadsPath+ref.SHA256, nil)
	req.Header.Set("Tus-Resumable", tusVersion)
	res := httptest.NewRecorder()
	s.Handler().ServeHTTP(res, req)
	if res.Code != http.StatusOK || res.Header().Get("Upload-Offset") != "1" {
		t.Fatalf("HEAD during upload handoff: %d, offset %s", res.Code, res.Header().Get("Upload-Offset"))
	}
}
