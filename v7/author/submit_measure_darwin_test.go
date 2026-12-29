package author

import (
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"
	"unsafe"

	"mycelium/v7/contract"
	"mycelium/v7/localfs"
)

func TestMeasureSubmitWrites(t *testing.T) {
	const child = "MYCE_MEASURE_SUBMIT_CHILD"
	if mode := os.Getenv(child); mode != "" {
		if _, err := io.Copy(io.Discard, os.Stdin); err != nil {
			t.Fatal(err)
		}
		written := func() uint64 {
			var usage [64]uint64
			if _, _, errno := syscall.Syscall6(336, 9, uintptr(os.Getpid()), 4, 0, uintptr(unsafe.Pointer(&usage)), 0); errno != 0 {
				t.Fatal(errno)
			}
			return usage[19]
		}
		overrides := contract.Overrides{}
		if mode == "input" {
			overrides.Inputs = map[string]string{"model.bin": "model.bin"}
		} else if mode != "changed" {
			overrides.Key = mode
		}
		before, start := written(), time.Now()
		sub, release := freezeEntry(t, "", "", overrides)
		fmt.Printf("freeze %s bytes=%d elapsed_ms=%d files=%s key=%s\n", mode, written()-before,
			time.Since(start).Milliseconds(), digest(sub.Spec.Files), sub.Spec.SubmissionKey)
		release()
		return
	}
	if os.Getenv("MYCE_MEASURE_SUBMIT") == "" {
		t.Skip("opt-in disk write measurement")
	}

	t.Chdir(project(t, "synth", true))
	if err := localfs.Clone("uv.lock", "probe"); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove("probe"); err != nil {
		t.Fatal(err)
	}
	sparse := func(name string, size int64) {
		f, err := os.Create(name)
		if err != nil {
			t.Fatal(err)
		}
		if err := f.Truncate(size); err != nil {
			t.Fatal(err)
		}
		if err := f.Close(); err != nil {
			t.Fatal(err)
		}
	}
	run := func(modes ...string) {
		type process struct {
			cmd  *exec.Cmd
			gate io.WriteCloser
			log  *strings.Builder
		}
		processes := make([]process, 0, len(modes))
		for _, mode := range modes {
			cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestMeasureSubmitWrites$")
			cmd.Env = append(os.Environ(), child+"="+mode)
			log := new(strings.Builder)
			cmd.Stdout, cmd.Stderr = log, log
			gate, err := cmd.StdinPipe()
			if err != nil {
				t.Fatal(err)
			}
			if err := cmd.Start(); err != nil {
				t.Fatal(err)
			}
			processes = append(processes, process{cmd, gate, log})
		}
		for _, p := range processes {
			if err := p.gate.Close(); err != nil {
				t.Error(err)
			}
		}
		for _, p := range processes {
			err := p.cmd.Wait()
			t.Log(strings.TrimSpace(p.log.String()))
			if err != nil {
				t.Error(err)
			}
		}
		if t.Failed() {
			t.FailNow()
		}
	}
	if err := os.WriteFile(filepath.Join(".git", "info", "exclude"), []byte("/model.bin\n"), 0600); err != nil {
		t.Fatal(err)
	}
	sparse("model.bin", 360<<20)
	run("input")
	if err := os.Remove("model.bin"); err != nil {
		t.Fatal(err)
	}
	git := func(args ...string) {
		t.Helper()
		if out, err := exec.Command("git", args...).CombinedOutput(); err != nil {
			t.Fatalf("git %v: %s: %v", args, out, err)
		}
	}
	for i := range 7 {
		name := fmt.Sprintf("payload-%d", i)
		sparse(name, 40<<20)
		git("add", name)
	}
	commit := func() {
		git("-c", "user.name=fixture", "-c", "user.email=fixture@example.invalid", "commit", "-qm", "fixture")
	}
	commit()
	warm, release := freezeEntry(t, "", "", contract.Overrides{Key: "warm"})
	release()
	if err := RecordJob(warm.Receipt, contract.Job{ID: "accepted", State: contract.StateSucceeded}); err != nil {
		t.Fatal(err)
	}

	f, err := os.OpenFile("payload-3", os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteAt([]byte{1}, 20<<20); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	git("add", "payload-3")
	commit()
	run("changed")

	// Simulate a publisher staying in the critical section past the old
	// one-second reader deadline. All five readers see the same warm cache.
	unlock, err := lockCheckout(t.Context(), filepath.Join(".git", "myce-source.lock"), nil, "", "")
	if err != nil {
		t.Fatal(err)
	}
	defer unlock()
	run("burst-1", "burst-2", "burst-3", "burst-4", "burst-5")
}
