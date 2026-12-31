package planrecord

import (
	"bytes"
	"compress/gzip"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/klauspost/compress/zstd"
	"github.com/ugorji/go/codec"

	"mycelium/v7/contract"
	"mycelium/v7/pour"
)

func fixture(jobs int) contract.Snapshot {
	now := time.Date(2026, 1, 2, 3, 4, 5, 123456789, time.UTC)
	target := contract.ExecutionTarget{OS: "linux", Arch: "amd64", Platform: "cpu"}
	var s contract.Snapshot
	s.Now, s.StoreHost = now, "first"
	for _, id := range []string{"first", "second"} {
		s.Machines = append(s.Machines, contract.MachineView{ID: id, Fresh: true, Lending: true, SetupPermits: 2,
			Inventory: contract.Inventory{Kind: contract.MachineKind{OS: target.OS, Arch: target.Arch, Platforms: []string{"cpu"}}, LogicalCPUs: 8, RAMBytes: 32 << 30},
			Sample:    contract.Sample{At: now, FreeCPUs: 8, Pools: []contract.Pool{{Name: "ram", CapacityBytes: 32 << 30, FreeBytes: 32 << 30}}}})
	}
	for i := range jobs {
		id := fmt.Sprintf("job-%04d", i)
		j := contract.JobView{ID: id, Project: "trial", Class: "experiment", State: contract.StateQueued, Ready: true, Queued: now,
			Work: contract.WorkKey(id), Variants: []contract.Variant{{Target: target, CPUCores: 2, FirstRunHost: 4 << 30}},
			Estimates: map[contract.RouteKey]contract.Estimate{
				{Machine: "first"}:  {Duration: time.Minute, Cores: 2, PeakHost: 4 << 30, Success: 1},
				{Machine: "second"}: {Duration: 10 * time.Second, Cores: 2, PeakHost: 4 << 30, Success: 1},
			}}
		if i == 1 {
			j.Allowed = []string{} // empty denies every machine
		}
		s.Jobs = append(s.Jobs, j)
	}
	return s
}

func privateDir(t *testing.T) string {
	t.Helper()
	dir := filepath.Join(t.TempDir(), "capture")
	if err := os.Mkdir(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	return dir
}

func TestPlanRecordingReplaysLearnedPricesAndDenyAll(t *testing.T) {
	dir := privateDir(t)
	r := Open(dir)
	snap := fixture(500)
	want := pour.New().Plan(snap)
	if !slices.ContainsFunc(want.Starts, func(st contract.Start) bool {
		return st.Job == snap.Jobs[0].ID && st.Machine == "second"
	}) || slices.ContainsFunc(want.Starts, func(st contract.Start) bool { return st.Job == snap.Jobs[1].ID }) {
		t.Fatal("fixture did not exercise both learned prices and the empty allow-list")
	}
	r.Offer(snap, want)
	r.Close()

	entries, err := os.ReadDir(dir)
	if err != nil || len(entries) != 1 {
		t.Fatalf("got %d recording segments: %v", len(entries), err)
	}
	info, err := entries[0].Info()
	if err != nil || info.Mode().Perm() != 0o600 {
		t.Fatalf("capture permissions: %v, %v", info, err)
	}
	t.Logf("%d jobs and %d eligible machines, compressed frame %d bytes", len(snap.Jobs), len(snap.Machines), info.Size())
	file, err := os.Open(filepath.Join(dir, info.Name()))
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	decode, stream, err := Read(file)
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Close()
	var frame Frame
	if err := decode.Decode(&frame); err != nil {
		t.Fatal(err)
	}
	if frame.Input.StoreHost == snap.StoreHost || frame.Input.StoreHost != frame.Input.Machines[0].ID || !frame.Input.Now.Equal(snap.Now) || frame.Input.Jobs[1].Allowed == nil {
		t.Fatal("recorded frame lost planner inputs")
	}
	if got := pour.New().Plan(frame.Input); !SameActions(got, frame.Plan) {
		t.Fatalf("replayed plan changed: %d starts versus %d, %d reasons versus %d", len(got.Starts), len(want.Starts), len(got.Reasons), len(want.Reasons))
	}
	if len(frame.Plan.Starts) != len(want.Starts) || frame.Plan.Starts[0].Machine != frame.Input.Machines[1].ID {
		t.Fatal("recording changed the committed plan")
	}
	if err := decode.Decode(new(Frame)); !errors.Is(err, io.EOF) {
		t.Fatalf("recording did not end cleanly: %v", err)
	}
}

func TestPlanRecordingCapsIncludePriorSegments(t *testing.T) {
	dir := privateDir(t)
	root, lock, err := openLocal(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	defer lock.Close()
	if second, secondLock, err := openLocal(dir); err == nil {
		_ = secondLock.Close()
		_ = second.Close()
		t.Fatal("two writers opened the same recording directory")
	}
	s := fixture(2)
	frame := Frame{Input: s, Plan: pour.New().Plan(s)}
	w := &writer{root: root, days: map[string]int64{}, dayLimit: dayLimit, totalLimit: totalLimit}
	at := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	size, err := w.write(at, frame)
	if err != nil || size == 0 {
		t.Fatalf("initial frame: %d bytes, %v", size, err)
	}
	if err := w.file.Close(); err != nil {
		t.Fatal(err)
	}
	// Simulate a restarted writer with a tiny daily budget and a total
	// budget that can fit one more frame, but only on a later day.
	restarted := &writer{root: root, projector: w.projector, days: map[string]int64{}, dayLimit: int64(size), totalLimit: 2 * int64(size)}
	if err := restarted.measure(lock); err != nil {
		t.Fatal(err)
	}
	if n, err := restarted.write(at.Add(time.Minute), frame); err != nil || n != 0 {
		t.Fatalf("restart reopened today's budget: %d bytes, %v", n, err)
	}
	if n, err := restarted.write(at.AddDate(0, 0, 1), frame); err != nil || n != size {
		t.Fatalf("next day wrote %d bytes, want %d: %v", n, size, err)
	}
	defer restarted.file.Close()
	if n, err := restarted.write(at.AddDate(0, 0, 2), frame); err != nil || n != 0 {
		t.Fatalf("total budget reopened: %d bytes, %v", n, err)
	}
	if restarted.losses[dailyLimit] != 1 || restarted.losses[directoryLimit] != 1 {
		t.Fatalf("wrong budget loss counts: %v", restarted.losses)
	}
}

func TestPlanRecordingSamplesQuietPassesAndDropsWhenBusy(t *testing.T) {
	dir := privateDir(t)
	r := Open(dir)
	s := fixture(2)
	r.Offer(s, contract.Plan{})
	s.Now = s.Now.Add(time.Second)
	r.Offer(s, contract.Plan{})
	r.Close()
	if r.seen != 2 || r.skipped != 1 || r.written != 1 {
		t.Fatalf("quiet sample counts: %d, %d, %d", r.seen, r.skipped, r.written)
	}
	// Hold the writer still while offering two passes with a start.
	r = &Recorder{queue: make(chan pairing, 1)}
	plan := pour.New().Plan(s)
	if len(plan.Starts) == 0 {
		t.Fatal("fixture did not start a job")
	}
	r.Offer(s, plan)
	r.Offer(s, plan)
	<-r.queue
	r.Offer(s, plan)
	next := <-r.queue
	if next.seen != 3 || next.skipped != 0 || next.full != 1 {
		t.Fatalf("start passes did not bypass sampling: %+v", next)
	}
}

func TestPlanRecordingClosesDuringOffers(t *testing.T) {
	r := Open(privateDir(t))
	started, done := make(chan struct{}), make(chan struct{})
	s := fixture(2)
	plan := pour.New().Plan(s)
	go func() {
		defer close(done)
		r.Offer(s, plan)
		close(started)
		for range 100 {
			r.Offer(s, plan)
		}
	}()
	<-started
	r.Close()
	<-done
	if r.written == 0 {
		t.Fatal("close did not drain the recorder")
	}
}

func TestPlanRecordingStartupAndCloseWithBlockedDisk(t *testing.T) {
	entered, release := make(chan struct{}), make(chan struct{})
	defer close(release)
	opened := make(chan *Recorder, 1)
	go func() {
		opened <- startRecorder("unused", func(string) (*os.Root, *os.File, error) {
			close(entered)
			<-release
			return nil, nil, errors.New("blocked disk fixture")
		})
	}()
	var r *Recorder
	select {
	case r = <-opened:
	case <-time.After(closeLimit):
		t.Fatal("recorder startup waited for the filesystem")
	}
	<-entered
	r.Offer(fixture(1), contract.Plan{})
	start := time.Now()
	r.Close()
	if elapsed := time.Since(start); elapsed > closeLimit+500*time.Millisecond || !r.disabled.Load() {
		t.Fatalf("recorder shutdown did not abandon blocked disk after %v", elapsed)
	}
}

func TestPlanRecordingDropsIncompleteMember(t *testing.T) {
	dir := privateDir(t)
	root, lock, err := openLocal(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	defer lock.Close()
	w := &writer{root: root, days: map[string]int64{}, dayLimit: dayLimit, totalLimit: totalLimit}
	s := fixture(1)
	frame := Frame{Input: s, Plan: pour.New().Plan(s)}
	first, err := w.write(s.Now, frame)
	if err != nil {
		t.Fatal(err)
	}
	next, err := w.write(s.Now.Add(time.Second), frame)
	if err != nil {
		t.Fatal(err)
	}
	if err := w.file.Close(); err != nil {
		t.Fatal(err)
	}
	payload, err := os.ReadFile(w.file.Name())
	if err != nil {
		t.Fatal(err)
	}
	for _, tail := range []int{1, next / 2, next - 1, next} {
		decode, stream, err := Read(bytes.NewReader(payload[:first+tail]))
		if err != nil {
			t.Fatal(err)
		}
		var got Frame
		if err := decode.Decode(&got); err != nil || !SameActions(pour.New().Plan(got.Input), got.Plan) {
			t.Fatalf("lost intact frame before %d trailing bytes: %v", tail, err)
		}
		if tail == next {
			if err := decode.Decode(new(Frame)); err != nil {
				t.Fatal(err)
			}
		}
		if err := decode.Decode(new(Frame)); !errors.Is(err, io.EOF) {
			t.Fatalf("%d trailing bytes: want EOF, got %v", tail, err)
		}
		if err := stream.Close(); err != nil {
			t.Fatal(err)
		}
	}
}

func TestPlanRecordingRejectsLargeFrameBeforeProjection(t *testing.T) {
	w := &writer{days: map[string]int64{}, dayLimit: dayLimit, totalLimit: totalLimit}
	now := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	for _, sizes := range [][2]int{{maxFrameJobs + 1, 1}, {1, maxFrameHosts + 1}, {maxFrameJobs, maxFrameHosts}} {
		frame := Frame{Input: contract.Snapshot{
			Jobs: make([]contract.JobView, sizes[0]), Machines: make([]contract.MachineView, sizes[1]),
		}}
		if size, err := w.write(now, frame); size != 0 || err != nil || w.projector.key != "" || w.packed.stream != nil {
			t.Fatalf("oversize frame reached setup: size=%d err=%v", size, err)
		}
	}
	if w.losses[frameTooLarge] != 3 {
		t.Fatalf("wrong oversized loss count: %v", w.losses)
	}
}

func BenchmarkPlanRecording450Jobs(b *testing.B) {
	dir := b.TempDir()
	if err := os.Chmod(dir, 0o700); err != nil {
		b.Fatal(err)
	}
	root, lock, err := openLocal(dir)
	if err != nil {
		b.Fatal(err)
	}
	defer root.Close()
	defer lock.Close()
	s := fixture(450)
	for i := range 3 {
		m := s.Machines[0]
		m.ID = fmt.Sprintf("extra-%d", i)
		s.Machines = append(s.Machines, m)
		for j := range s.Jobs {
			s.Jobs[j].Estimates[contract.RouteKey{Machine: m.ID}] = s.Jobs[j].Estimates[contract.RouteKey{Machine: "first"}]
		}
	}
	f := Frame{Input: s, Plan: pour.New().Plan(s)}
	w := &writer{root: root, days: map[string]int64{}, dayLimit: dayLimit, totalLimit: totalLimit}
	b.ReportAllocs()
	var size int
	for b.Loop() {
		size, err = w.write(s.Now, f)
		if err != nil || size == 0 {
			b.Fatalf("write returned %d bytes: %v", size, err)
		}
	}
	b.StopTimer()
	b.ReportMetric(float64(size), "encoded-B/frame")
	if err := w.file.Close(); err != nil {
		b.Fatal(err)
	}
}

func TestPlanRecordingStartsWithFullDirectory(t *testing.T) {
	dir := privateDir(t)
	const segments = 48
	for i := range segments {
		file, err := os.OpenFile(filepath.Join(dir, fmt.Sprintf("2026-01-01_%d%s", i, []string{legacySuffix, suffix}[i%2])), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
		if err != nil {
			t.Fatal(err)
		}
		// Logical sizes only; populate the directory without writing 6 GiB.
		if err := errors.Join(file.Truncate(totalLimit/segments), file.Close()); err != nil {
			t.Fatal(err)
		}
	}
	start := time.Now()
	r := Open(dir)
	opened := time.Since(start)
	r.Offer(fixture(1), contract.Plan{})
	r.Close()
	entries, err := os.ReadDir(dir)
	if err != nil || len(entries) != segments {
		t.Fatalf("full recording directory grew: %d entries, %v", len(entries), err)
	}
	t.Logf("open with %d sparse segments totaling 6 GiB: %v; open through close: %v", segments, opened, time.Since(start))
}

func TestPlanRecordingReadsLegacyGzip(t *testing.T) {
	var encoded bytes.Buffer
	old := gzip.NewWriter(&encoded)
	now := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	for i := range 2 {
		old.Reset(&encoded)
		old.Extra = []byte(legacyFormat)
		frame := Frame{Input: contract.Snapshot{Now: now.Add(time.Duration(i) * time.Second)}}
		if err := codec.NewEncoder(old, handle).Encode(&frame); err != nil {
			t.Fatal(err)
		}
		if err := old.Close(); err != nil {
			t.Fatal(err)
		}
	}
	r, closer, err := Read(&encoded)
	if err != nil {
		t.Fatal(err)
	}
	defer closer.Close()
	for i := range 2 {
		var frame Frame
		if err := r.Decode(&frame); err != nil || !frame.Input.Now.Equal(now.Add(time.Duration(i)*time.Second)) {
			t.Fatalf("legacy frame %d: %v", i, err)
		}
	}
	if err := r.Decode(new(Frame)); !errors.Is(err, io.EOF) {
		t.Fatalf("legacy end: %v", err)
	}
}

func TestPlanRecordingRejectsDamagedPayload(t *testing.T) {
	var encoded bytes.Buffer
	z, err := zstd.NewWriter(&encoded)
	if err != nil {
		t.Fatal(err)
	}
	// One complete payload with an incorrect checksum in a valid Zstd stream.
	header := captureHeader([]byte{0xc0})
	payload := append([]byte(zstdFormat), header[:]...)
	if _, err := z.Write(append(payload, 0xc1)); err != nil {
		t.Fatal(err)
	}
	if err := z.Close(); err != nil {
		t.Fatal(err)
	}
	r, closer, err := Read(&encoded)
	if err != nil {
		t.Fatal(err)
	}
	defer closer.Close()
	if err := r.Decode(new(Frame)); err == nil || errors.Is(err, io.EOF) {
		t.Fatalf("damaged frame must fail rather than end the stream: %v", err)
	}
}

func TestPlanRecordingRejectsDamagedLengthBeforeLaterPass(t *testing.T) {
	var encoded bytes.Buffer
	z, err := zstd.NewWriter(&encoded, zstd.WithEncoderConcurrency(1))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := io.WriteString(z, zstdFormat); err != nil {
		t.Fatal(err)
	}
	for i := range 3 {
		var payload bytes.Buffer
		if err := codec.NewEncoder(&payload, handle).Encode(&Frame{Skipped: uint64(i)}); err != nil {
			t.Fatal(err)
		}
		header := captureHeader(payload.Bytes())
		if i == 1 {
			// Keep the length below the raw limit but beyond the available
			// bytes. The complete third pass must not look like torn data.
			header[2] ^= 1
		}
		if _, err := z.Write(header[:]); err != nil {
			t.Fatal(err)
		}
		if _, err := z.Write(payload.Bytes()); err != nil {
			t.Fatal(err)
		}
		if err := z.Flush(); err != nil {
			t.Fatal(err)
		}
	}
	// Simulate a process exit without the stream footer.
	r, closer, err := Read(&encoded)
	if err != nil {
		t.Fatal(err)
	}
	defer closer.Close()
	if err := r.Decode(new(Frame)); err != nil {
		t.Fatal(err)
	}
	if err := r.Decode(new(Frame)); err == nil || errors.Is(err, io.EOF) {
		t.Fatalf("complete damaged header must fail rather than end the stream: %v", err)
	}
}
