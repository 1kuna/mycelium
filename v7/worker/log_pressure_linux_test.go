package worker

import (
	"bytes"
	"errors"
	"os"
	"syscall"
	"testing"

	"mycelium/v7/contract"
)

func TestSpoolContinuesAfterDiskFills(t *testing.T) {
	root := t.TempDir()
	spool, err := openSpool(root)
	if err != nil {
		t.Fatal(err)
	}
	defer spool.close()
	full, err := os.OpenFile("/dev/full", os.O_WRONLY, 0)
	if err != nil {
		t.Skip(err)
	}
	defer full.Close()
	file := spool.f
	spool.f = full
	_, err = spool.Write([]byte("lost"))
	spool.f = file
	if !errors.Is(err, syscall.ENOSPC) {
		t.Fatalf("full spool write: %v", err)
	}
	if _, err := spool.Write([]byte("recovered\n")); err != nil {
		t.Fatalf("spool did not resume: %v", err)
	}
	spool.close()
	spool, err = openSpool(root)
	if err != nil {
		t.Fatal(err)
	}
	defer spool.close()
	api := &gapLogAPI{}
	w := &worker{cfg: Config{API: api}}
	if err := w.flushAttempt(t.Context(), &attempt{ref: ref1, spool: spool}, true); err != nil {
		t.Fatal(err)
	}
	if api.from == nil || *api.from != 0 || api.end != 14 || api.text != "recovered\n" {
		t.Fatalf("queue got end %d and output %q", api.end, api.text)
	}
}

func TestOfflineSpoolCapsAllocatedBytes(t *testing.T) {
	spool, err := openSpool(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer spool.close()
	// At most 272 MiB of writes into an isolated file, with no queue.
	data := bytes.Repeat([]byte("a"), 1<<20)
	for range contract.RunningLogBytes/len(data) + 16 {
		if _, err := spool.Write(data); err != nil {
			t.Fatal(err)
		}
	}
	info, err := spool.f.Stat()
	if err != nil {
		t.Fatal(err)
	}
	if got := info.Sys().(*syscall.Stat_t).Blocks * 512; got > contract.RunningLogBytes+1<<20 {
		t.Fatalf("offline spool allocated %d bytes", got)
	}
}
