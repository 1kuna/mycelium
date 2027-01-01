package standby

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"
)

func TestHungDiskEndsTheLead(t *testing.T) {
	const child = "MYCE_TEST_HUNG_DISK"
	if mode := os.Getenv(child); mode != "" {
		f := newFleet(t, "home", "b", "c")
		f.start("home", true)
		f.becomes("home b c", "")
		lead := f.members["home"].Node
		stall := 200 * time.Millisecond
		if mode == "probe recovers after copy" {
			stall = time.Second
		}
		resume := make(chan struct{})
		entered := make(chan struct{}, 1)
		n := &Node{
			Raft:   lead.Raft,
			file:   lead.file,
			cfg:    Config{Queue: lead.cfg.Queue, Stall: stall},
			probe:  func(string) error { entered <- struct{}{}; <-resume; return nil },
			failed: make(chan struct{}),
		}
		over := make(chan struct{})
		if mode == "earlier lead" {
			last := make(chan struct{})
			var previous leadProgress
			previous.synced()
			go n.watchDisk(last, &previous)
			<-entered
			close(last)
		}
		var progress leadProgress
		switch mode {
		case "finished copy":
			lastFlush := time.Now().Add(-2 * stall)
			progress.flushed.Store(&lastFlush)
		case "clone reads":
			progress.gotOn()
			go func() {
				for range time.Tick(stall / 4) {
					progress.gotOn()
				}
			}()
		case "active flushes":
			go func() {
				for range 12 {
					progress.synced()
					time.Sleep(stall / 4)
				}
				fmt.Fprintln(os.Stderr, "flushes kept the lead")
			}()
		}
		go n.watchDisk(over, &progress)
		if mode == "probe recovers after copy" {
			<-entered
			probe := n.tryDisk("") // share the probe that is still waiting
			time.Sleep(2 * stall / 3)
			progress.synced() // A preceding flush can be the last one even if the copy finishes by cloning.
			_, err := n.takes(true, &progress)
			must(t, err)
			if progress.flushed.Load() == nil {
				t.Fatal("finishing the copy erased the last flush")
			}
			time.Sleep(2 * stall / 3)
			close(resume)
			<-probe.done
			close(over)
			return
		}
		if mode == "active flushes" {
			time.Sleep(6 * stall)
			t.Fatal("hung leader passed two stall windows after flushing")
		}
		time.Sleep(2 * stall)
		t.Fatal("hung leader passed two stall windows")
	}
	for _, mode := range []string{"finished copy", "clone reads", "earlier lead", "active flushes", "probe recovers after copy"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
			defer cancel()
			cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestHungDiskEndsTheLead$", "-test.v")
			cmd.Env = append(os.Environ(), child+"="+mode)
			out, err := cmd.CombinedOutput()
			if mode == "probe recovers after copy" {
				if err != nil {
					t.Fatalf("probe did not get time to recover after the final flush: %v\n%s", err, out)
				}
				return
			}
			if mode == "active flushes" && !strings.Contains(string(out), "flushes kept the lead") {
				t.Fatalf("watchdog ended a copy that made progress: %v\n%s", err, out)
			}
			if err == nil || !strings.Contains(string(out), "disk took no write") {
				t.Fatalf("expected watchdog exit: %v\n%s", err, out)
			}
		})
	}
}
