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
		const stall = 200 * time.Millisecond
		entered := make(chan struct{}, 1)
		n := &Node{
			Raft:   lead.Raft,
			cfg:    Config{Queue: lead.cfg.Queue, Stall: stall},
			probe:  func(string) error { entered <- struct{}{}; select {} },
			failed: make(chan struct{}),
		}
		over := make(chan struct{})
		if mode == "earlier lead" {
			last := make(chan struct{})
			go n.watchDisk(last, &leadProgress{})
			<-entered
			close(last)
		}
		var progress leadProgress
		switch mode {
		case "finished copy":
			progress.synced()
			progress.flushed.Store(nil)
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
				progress.flushed.Store(nil)
				fmt.Fprintln(os.Stderr, "flushes kept the lead")
			}()
		}
		go n.watchDisk(over, &progress)
		if mode == "active flushes" {
			time.Sleep(6 * stall)
			t.Fatal("hung leader passed two stall windows after flushing")
		}
		time.Sleep(2 * stall)
		t.Fatal("hung leader passed two stall windows")
	}
	for _, mode := range []string{"finished copy", "clone reads", "earlier lead", "active flushes"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
			defer cancel()
			cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestHungDiskEndsTheLead$", "-test.v")
			cmd.Env = append(os.Environ(), child+"="+mode)
			out, err := cmd.CombinedOutput()
			if mode == "active flushes" && !strings.Contains(string(out), "flushes kept the lead") {
				t.Fatalf("watchdog ended a copy that made progress: %v\n%s", err, out)
			}
			if err == nil || !strings.Contains(string(out), "disk took no write") {
				t.Fatalf("expected watchdog exit: %v\n%s", err, out)
			}
		})
	}
}
