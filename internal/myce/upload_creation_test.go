package myce

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func creationRequest(ctx context.Context, ref FileRef) *http.Request {
	r := httptest.NewRequest(http.MethodPost, "/api/files/uploads/", nil).WithContext(ctx)
	r.Header.Set("Tus-Resumable", "1.0.0")
	setUploadHeaders(r, ref)
	return r
}
func creationRef(text string) FileRef {
	sum := sha256.Sum256([]byte(text))
	return FileRef{SHA256: hex.EncodeToString(sum[:]), SizeBytes: int64(len(text))}
}
func creationStore(t *testing.T, limit int64) (*Queue, *FileStore) {
	t.Helper()
	q, _ := fixture(t)
	if err := q.ConfigureFileStore(t.TempDir(), limit, false); err != nil {
		t.Fatal(err)
	}
	return q, q.files
}

func TestUploadCreationBurst(t *testing.T) {
	_, s := creationStore(t, 1<<20)
	record := s.recordUpload
	// Model a queue-lock wait at each purpose lookup that ends only once all 30
	// creations are waiting together. Concurrent readers reach that point; a
	// global store lock serializes them and never does, which the backstop
	// below reports. No wall-clock budget is involved.
	const creations = 30
	var waiting atomic.Int32
	together := make(chan struct{})
	release := sync.OnceFunc(func() { close(together) })
	s.recordUpload = func(hash, purpose string, created bool, contexts ...context.Context) error {
		ctx := requestContext(contexts)
		if waiting.Add(1) == creations {
			release()
		}
		select {
		case <-together:
		case <-ctx.Done():
			return ctx.Err()
		}
		return record(hash, purpose, created, contexts...)
	}
	var wg sync.WaitGroup
	defer release() // Free a serialized holder so a failed run can clean up.
	for i := 0; i < creations; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			w := httptest.NewRecorder()
			s.serveUpload(w, creationRequest(context.Background(), creationRef(fmt.Sprintf("input-%02d", i))))
			if w.Code != http.StatusCreated {
				t.Errorf("creation %d: %d %s", i, w.Code, w.Body.String())
			}
		}(i)
	}
	returnsWhileBlocked(t, "upload creations (serialized)", wg.Wait)
}

func TestUploadCreationCancelledQueueWait(t *testing.T) {
	q, s := creationStore(t, 8)
	entered := make(chan struct{})
	record := s.recordUpload
	var once sync.Once
	s.recordUpload = func(hash, purpose string, created bool, contexts ...context.Context) error {
		once.Do(func() { q.mu.Lock(); close(entered) })
		return record(hash, purpose, created, contexts...)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan struct{})
	ref := creationRef("12345678")
	go func() { defer close(done); s.serveUpload(httptest.NewRecorder(), creationRequest(ctx, ref)) }()
	<-entered
	cancel()
	select {
	case <-done:
	case <-time.After(testWaitTimeout):
		q.mu.Unlock()
		<-done
		t.Fatal("cancelled creation waited for q.mu")
	}
	q.mu.Unlock()
	w := httptest.NewRecorder()
	s.serveUpload(w, creationRequest(context.Background(), creationRef("abcdefgh")))
	if w.Code != http.StatusCreated {
		t.Fatalf("reservation not released: %d %s", w.Code, w.Body.String())
	}
	if _, err := os.Stat(filepath.Join(s.root, "uploads", ref.SHA256)); !os.IsNotExist(err) {
		t.Fatalf("abandoned creation wrote bytes: %v", err)
	}
}

func TestUploadCreationConcurrentCapacityAndDedupe(t *testing.T) {
	_, s := creationStore(t, 8)
	start := make(chan struct{})
	responses := make(chan int, 30)
	for i := 0; i < 30; i++ {
		go func(i int) {
			<-start
			w := httptest.NewRecorder()
			s.serveUpload(w, creationRequest(context.Background(), creationRef(fmt.Sprintf("%08d", i))))
			responses <- w.Code
		}(i)
	}
	close(start)
	accepted := 0
	for i := 0; i < 30; i++ {
		code := <-responses
		if code == 201 {
			accepted++
		} else if code != 507 {
			t.Errorf("unexpected status %d", code)
		}
	}
	if accepted != 1 {
		t.Fatalf("accepted %d uploads for one slot", accepted)
	}
}

func TestUploadCreationExistingBlobDedupe(t *testing.T) {
	_, s := creationStore(t, 8)
	ref := creationRef("12345678")
	if err := os.WriteFile(s.blob(ref), []byte("12345678"), 0600); err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for i := 0; i < 30; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			w := httptest.NewRecorder()
			s.serveUpload(w, creationRequest(context.Background(), ref))
			if w.Code != 201 {
				t.Errorf("dedupe: %d %s", w.Code, w.Body.String())
			}
		}()
	}
	wg.Wait()
	if err := s.verify(context.Background(), ref); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(s.root, "uploads", ref.SHA256)); !os.IsNotExist(err) {
		t.Fatalf("dedupe created upload: %v", err)
	}
}

func TestUploadCreationMixedAdmission(t *testing.T) {
	for _, kind := range []string{"bundle", "async"} {
		t.Run(kind, func(t *testing.T) {
			q, s := creationStore(t, 1<<20)
			entered, release := make(chan struct{}), make(chan struct{})
			done := make(chan error, 1)
			if kind == "bundle" {
				record := s.recordBundle
				s.recordBundle = func(hash string, created bool, contexts ...context.Context) error {
					close(entered)
					<-release
					return record(hash, created, contexts...)
				}
				go func() {
					files := map[string][]byte{"a": []byte("bundle")}
					var ref *FileRef
					done <- s.freezeFiles(&files, &ref, "", nil)
				}()
			} else {
				q.deliveryRoot = q.root
				q.checkpointProbe = func() bool { close(entered); <-release; return true }
				go func() { _, err := q.SubmitContext(context.Background(), asyncDeliverySpec()); done <- err }()
			}
			<-entered
			uploadDone := make(chan int, 1)
			go func() {
				w := httptest.NewRecorder()
				s.serveUpload(w, creationRequest(context.Background(), creationRef("unrelated")))
				uploadDone <- w.Code
			}()
			select {
			case code := <-uploadDone:
				if code != 201 {
					t.Errorf("unrelated upload: %d", code)
				}
			case <-time.After(testWaitTimeout):
				t.Error("unrelated upload blocked behind queue persistence")
			}
			close(release)
			if err := <-done; err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestUploadCreationCancelledFinish(t *testing.T) {
	q, s := creationStore(t, 8)
	entered := make(chan struct{})
	publish := s.publishUpload
	s.publishUpload = func(ctx context.Context, hash, purpose string) error {
		q.mu.Lock()
		close(entered)
		return publish(ctx, hash, purpose)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan struct{})
	go func() {
		defer close(done)
		s.serveUpload(httptest.NewRecorder(), creationRequest(ctx, creationRef("")))
	}()
	<-entered
	cancel()
	select {
	case <-done:
	case <-time.After(testWaitTimeout):
		q.mu.Unlock()
		<-done
		t.Fatal("POST finish ignored cancellation")
	}
	q.mu.Unlock()
}

func TestUploadCancelledTransactionTiming(t *testing.T) {
	q, _ := fixture(t)
	for i := 0; i < 20; i++ {
		q.mu.Lock()
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		timing := newQueueUpdateTiming()
		go func() {
			done <- q.updateUploadRequest(ctx, func() error { t.Error("cancelled transaction ran"); return nil }, timing)
		}()
		time.Sleep(time.Millisecond)
		cancel()
		if err := <-done; err != context.Canceled {
			t.Fatalf("cancelled upload: %v", err)
		}
		timing.logLaunch(false)
		q.mu.Unlock()
	}
}

func TestUploadCreationResultReservationHandoff(t *testing.T) {
	for _, cancelCreation := range []bool{false, true} {
		t.Run(fmt.Sprint(cancelCreation), func(t *testing.T) {
			q, s := creationStore(t, 100)
			q.deliveryRoot = q.root
			m := machine("publisher", "fake")
			check(t, q, m, nil)
			spec := asyncDeliverySpec()
			spec.Disk.OutputBytes = 40
			if cancelCreation {
				spec.Disk.OutputBytes = 10
			}
			j := submit(t, q, spec)
			assigned := check(t, q, m, nil).Job
			if assigned == nil || assigned.ID != j.ID {
				t.Fatal("missing assignment")
			}
			output := creationRef(strings.Repeat("x", 40))
			if cancelCreation {
				output = creationRef(strings.Repeat("x", 80))
			}
			var cancel context.CancelFunc
			var creationDone chan struct{}
			if cancelCreation {
				ctx, stop := context.WithCancel(context.Background())
				cancel = stop
				defer cancel()
				entered := make(chan struct{})
				record := s.recordUpload
				s.recordUpload = func(hash, purpose string, created bool, contexts ...context.Context) error {
					if hash == output.SHA256 {
						close(entered)
						<-ctx.Done()
						return ctx.Err()
					}
					return record(hash, purpose, created, contexts...)
				}
				creationDone = make(chan struct{})
				go func() { defer close(creationDone); s.serveUpload(httptest.NewRecorder(), creationRequest(ctx, output)) }()
				<-entered
			}
			entered, release := make(chan struct{}), make(chan struct{})
			q.checkpointProbe = func() bool { close(entered); <-release; return true }
			r := result(assigned, true)
			r.OutputRefs = FileManifest{"out.txt": output}
			reservationDone := make(chan error, 1)
			go func() { reservationDone <- q.reserveDeliveryResult(context.Background(), r) }()
			<-entered
			if cancelCreation {
				cancel()
				<-creationDone
			}
			otherSize := 30
			if cancelCreation {
				otherSize = 90
			}
			w := httptest.NewRecorder()
			s.serveUpload(w, creationRequest(context.Background(), creationRef(strings.Repeat("y", otherSize))))
			if w.Code != 201 {
				t.Errorf("unrelated upload was double-counted: %d %s", w.Code, w.Body.String())
			}
			close(release)
			err := <-reservationDone
			if cancelCreation && err == nil {
				t.Fatal("result admitted against cancelled backing allocation")
			}
			if !cancelCreation && err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestUploadCreationPhysicalSampleDuringBundle(t *testing.T) {
	_, s := creationStore(t, 1000)
	entered, release := make(chan struct{}), make(chan struct{})
	var first sync.Once
	s.diskProbe = func(string) (DiskReading, error) {
		first.Do(func() { close(entered); <-release })
		var used uint64
		for _, dir := range []string{"uploads", "blobs"} {
			entries, err := os.ReadDir(filepath.Join(s.root, dir))
			if err != nil {
				return DiskReading{}, err
			}
			for _, e := range entries {
				if strings.HasPrefix(e.Name(), ".bundle-") || len(e.Name()) == 64 {
					st, err := e.Info()
					if err != nil {
						return DiskReading{}, err
					}
					used += uint64(st.Size())
				}
			}
		}
		return DiskReading{TotalBytes: 1 << 30, FreeBytes: (256 << 20) + 100 - used}, nil
	}
	// Only the first snapshot pauses after inventory. Concurrent bundle capacity
	// probes must remain independent of that pause.
	var calls atomic.Uint64
	probe := s.diskProbe
	s.diskProbe = func(path string) (DiskReading, error) {
		if calls.Add(1) == 1 {
			return probe(path)
		}
		var used uint64
		entries, err := os.ReadDir(filepath.Join(s.root, "blobs"))
		if err != nil {
			return DiskReading{}, err
		}
		for _, e := range entries {
			st, err := e.Info()
			if err != nil {
				return DiskReading{}, err
			}
			used += uint64(st.Size())
		}
		return DiskReading{TotalBytes: 1 << 30, FreeBytes: (256 << 20) + 100 - used}, nil
	}
	postDone := make(chan int, 1)
	go func() {
		w := httptest.NewRecorder()
		s.serveUpload(w, creationRequest(context.Background(), creationRef(strings.Repeat("a", 20))))
		postDone <- w.Code
	}()
	<-entered
	bundleReady := make(chan struct{})
	record := s.recordBundle
	s.recordBundle = func(hash string, created bool, contexts ...context.Context) error {
		close(bundleReady)
		return record(hash, created, contexts...)
	}
	bundleDone := make(chan error, 1)
	go func() {
		files := map[string][]byte{"f": []byte(strings.Repeat("z", 33))}
		var ref *FileRef
		bundleDone <- s.freezeFiles(&files, &ref, "", nil)
	}()
	<-bundleReady
	time.Sleep(100 * time.Millisecond)
	close(release)
	if code := <-postDone; code != 201 {
		t.Errorf("physical bytes counted twice: %d", code)
	}
	if err := <-bundleDone; err != nil {
		t.Fatal(err)
	}
}

func TestUploadCreationDuringClaimSweep(t *testing.T) {
	q, clock := fixture(t)
	s := q.files
	ref := creationRef("old input")
	if _, err := q.claimFileInput(context.Background(), Spec{Project: "test", Class: "experiment"}, ref); err != nil {
		t.Fatal(err)
	}
	clock.Advance(filePublicationGrace + time.Second)
	entered, release := make(chan struct{}), make(chan struct{})
	q.checkpointProbe = func() bool { close(entered); <-release; return true }
	claimDone := make(chan error, 1)
	go func() {
		_, err := q.claimFileInput(context.Background(), Spec{Project: "test", Class: "experiment"}, creationRef("next input"))
		claimDone <- err
	}()
	<-entered
	postDone := make(chan int, 1)
	go func() {
		w := httptest.NewRecorder()
		s.serveUpload(w, creationRequest(context.Background(), creationRef("unrelated")))
		postDone <- w.Code
	}()
	select {
	case code := <-postDone:
		if code != 201 {
			t.Errorf("unrelated upload: %d", code)
		}
	case <-time.After(testWaitTimeout):
		t.Error("upload blocked behind claim sweep queue wait")
	}
	close(release)
	if err := <-claimDone; err != nil {
		t.Fatal(err)
	}
}

func TestUploadCreationCancelledPressureClear(t *testing.T) {
	q, s := creationStore(t, 9)
	q.deliveryRoot = q.root
	spec := asyncDeliverySpec()
	spec.Class = "production"
	spec.Priority = "production"
	spec.Disk.OutputBytes = 1
	j := submit(t, q, spec)
	assigned := check(t, q, machine("writer", "fake"), nil).Job
	if assigned == nil || assigned.ID != j.ID {
		t.Fatal("missing production assignment")
	}
	// The real result-reservation refusal creates the job pressure condition.
	output := creationRef("0123456789")
	result := result(assigned, true)
	result.OutputRefs = FileManifest{"out.txt": output}
	if err := q.reserveDeliveryResult(context.Background(), result); err == nil {
		t.Fatal("expected capacity refusal")
	}
	q.mu.Lock()
	active := q.s.Health.Conditions["storage-write/job/"+j.ID].Active
	q.mu.Unlock()
	if !active {
		t.Fatal("missing real pressure condition")
	}
	entered := make(chan struct{})
	// Capture publication also uses this seam. Finish prior captures before
	// installing the one-shot lock holder for the pressure-clear transaction.
	drainAdmissionWait(t, q)
	var blocked atomic.Bool
	q.checkpointProbe = func() bool {
		if blocked.CompareAndSwap(false, true) {
			q.mu.Lock()
			close(entered)
		}
		return true
	}
	ctx, cancel := context.WithCancel(withFileStoreAttempt(context.Background(), *assigned))
	defer cancel()
	done := make(chan struct{})
	ref := creationRef("12345678")
	go func() {
		defer close(done)
		r := creationRequest(ctx, ref)
		fileStoreSubmissionHeaders(ctx, r)
		s.serveUpload(httptest.NewRecorder(), r)
	}()
	select {
	case <-entered:
	case <-time.After(testWaitTimeout):
		t.Fatal("pressure transaction not reached")
	}
	cancel()
	select {
	case <-done:
		q.mu.Unlock()
	case <-time.After(testWaitTimeout):
		s.mu.Lock()
		held := s.creations[ref.SHA256].length
		s.mu.Unlock()
		q.mu.Unlock()
		<-done
		t.Fatalf("cancelled POST remained blocked on pressure-clear updateRequest with %d bytes reserved", held)
	}
	s.mu.Lock()
	_, held := s.creations[ref.SHA256]
	s.mu.Unlock()
	if held {
		t.Fatal("cancelled pressure-clear POST retained its reservation")
	}
}
