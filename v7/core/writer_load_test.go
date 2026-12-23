package core

import (
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/internal/command"
	"mycelium/v7/internal/paged"
	"mycelium/v7/shared"
)

type writerLoadTimings struct {
	memberOwner
	mu      sync.Mutex
	longest time.Duration
	after   func(command.Op)
}

func (o *writerLoadTimings) Decide(ctx context.Context, term uint64, in command.Input, src *io.SectionReader, f command.Facts, background bool, fence func() error) (shared.Candidate, paged.Root, error) {
	c, root, err := o.memberOwner.Decide(ctx, term, in, src, f, background, fence)
	o.mu.Lock()
	o.longest = max(o.longest, c.Timing.Wait)
	o.mu.Unlock()
	if o.after != nil {
		o.after(in.Op)
	}
	return c, root, err
}

// Replay foreground queue traffic with a pinned cold reader and same-volume
// writeback. The ring bounds temporary disk use regardless of machine speed.
func TestMemberWriterUnderWriteback(t *testing.T) {
	m := latencyMember(t, latencyRetainedJobs, 0)
	data := m.exec.data
	timing := &writerLoadTimings{memberOwner: m.memberOwner}
	m.memberOwner = timing
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	var background sync.WaitGroup
	ready := make(chan struct{})
	background.Go(func() {
		err := data.Read(ctx, func(v *paged.View) error {
			return v.ReadStep(func(p *paged.View) error {
				if _, err := p.Next(paged.Key{}); err != nil {
					return err
				}
				close(ready)
				<-ctx.Done()
				return nil
			})
		})
		if ctx.Err() == nil {
			t.Errorf("cold reader: %v", err)
		}
	})
	defer func() { cancel(); background.Wait() }()
	select {
	case <-ready:
	case <-time.After(5 * time.Second):
		t.Fatal("cold reader did not start")
	}

	stage, err := os.Create(filepath.Join(m.exec.scratch, "staging-writeback"))
	must(t, err)
	defer os.Remove(stage.Name())
	written := make(chan struct{})
	background.Go(func() {
		defer stage.Close()
		block := make([]byte, 1<<20)
		for i := 0; ctx.Err() == nil; i++ {
			block[0] = byte(i)
			if _, err := stage.WriteAt(block, int64(i%32)*int64(len(block))); err != nil {
				t.Error(err)
				return
			}
			if i%4 == 0 {
				if err := stage.Sync(); err != nil {
					t.Error(err)
					return
				}
			}
			if i == 0 {
				close(written)
			}
		}
	})
	select {
	case <-written:
	case <-time.After(5 * time.Second):
		t.Fatal("staging writeback did not start")
	}
	background.Go(func() { data.RunCollection(ctx) })

	const rounds = 120
	var foreground sync.WaitGroup
	start := make(chan struct{})
	sample := func(name string, count int, call func(int) error) {
		foreground.Go(func() {
			<-start
			durations := make([]time.Duration, 0, count)
			var failures int
			for i := range count {
				at := time.Now()
				if err := call(i); err != nil {
					if failures == 0 {
						t.Errorf("%s %d: %v", name, i, err)
					}
					failures++
				}
				durations = append(durations, time.Since(at))
			}
			slices.Sort(durations)
			t.Logf("%s n=%d failures=%d p50=%v p99=%v max=%v", name, count, failures, durations[(count+1)/2-1], durations[(99*count+99)/100-1], durations[count-1])
		})
	}
	sample("check-in", rounds, func(i int) error {
		_, err := m.Checkin(ctx, workerRound(uint64(i+2)))
		return err
	})
	sample("submit", rounds, func(i int) error {
		s := spec("fixture")
		s.SubmissionKey = fmt.Sprintf("writeback-%d", i)
		_, err := m.Submit(ctx, contract.SubmitRequest{Spec: s})
		return err
	})
	sample("status", 12, func(int) error {
		_, err := m.View(ctx)
		return err
	})
	close(start)
	foreground.Wait()
	stats := data.Stats()
	wal := func() int64 {
		info, err := os.Stat(filepath.Join(m.exec.scratch, "projection.db-wal"))
		must(t, err)
		return info.Size()
	}
	t.Logf("longest decision writer wait=%v; during load reclaims=%d allocated=%d reusable=%d wal=%d", timing.longest, stats.Reclaims, stats.AllocatedBytes, stats.ReusableBytes, wal())
	cancel()
	background.Wait()
	must(t, data.CollectCycle(t.Context()))
	stats = data.Stats()
	t.Logf("after drain reclaims=%d allocated=%d reusable=%d wal=%d", stats.Reclaims, stats.AllocatedBytes, stats.ReusableBytes, wal())
	if stats.ReusableBytes == 0 {
		t.Fatal("collection did not recover reusable space")
	}
}

// A slow response must read the receipt and its planner image from the same
// generation after a later decision has already committed.
func TestMemberSubmitReplySurvivesFollowingCheckin(t *testing.T) {
	t.Parallel()
	m := latencyMember(t, 0, 0)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	committed, release := make(chan struct{}), make(chan struct{})
	resume := sync.OnceFunc(func() { close(release) })
	defer resume()
	m.memberOwner = &writerLoadTimings{memberOwner: m.memberOwner, after: func(op command.Op) {
		if op == command.Submit {
			close(committed)
			<-release
		}
	}}
	result, finished := make(chan error, 1), make(chan struct{})
	go func() {
		defer close(finished)
		s := spec("fixture")
		s.SubmissionKey = "interleaved"
		j, err := m.Submit(ctx, contract.SubmitRequest{Spec: s})
		if err == nil && j.ID == "" {
			err = fmt.Errorf("submit lost its job receipt")
		}
		result <- err
	}()
	defer func() { resume(); <-finished }()
	select {
	case <-committed:
	case <-ctx.Done():
		t.Fatal("submit did not commit")
	}
	_, err := m.Checkin(ctx, workerRound(2))
	must(t, err)
	resume()
	must(t, <-result)
}

func TestDecisionWriterHandsTurnToOlderForeground(t *testing.T) {
	t.Parallel()
	var writer decisionWriter
	ctx := t.Context()
	must(t, writer.acquire(ctx, false))
	admitted := make(chan int, 2)
	for i := range 2 {
		waiting := make(chan struct{}, 1)
		go func() {
			if err := writer.acquire(writerWaitContext{ctx, waiting}, false); err != nil {
				return
			}
			admitted <- i
			writer.release()
		}()
		<-waiting
	}
	writer.release()
	for i := range 2 {
		if got := <-admitted; got != i {
			t.Fatalf("foreground writer order: got %d, want %d", got, i)
		}
	}
}
