package runtime

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestScratchPeakThroughSupervisorExit(t *testing.T) {
	s := spec(t, `dd if=/dev/zero of=generated bs=4096 count=4 2>/dev/null
ln generated hard-link
dd if=/dev/zero of="$TMPDIR/temp" bs=4096 count=4 2>/dev/null
ln -s ../checkpoint ignored-link
dd if=/dev/zero of="$MYCE_CHECKPOINT_DIR/save" bs=4096 count=100 2>/dev/null`)
	s.Env["MYCE_CHECKPOINT_DIR"] = s.Dirs.Checkpoint
	p := start(t, New(Config{Slice: testSlice()}), s)
	exit := waitExitOf(t, p)
	if exit.Code != 0 || exit.ScratchPeak == nil || exit.ScratchPeak.Partial {
		t.Fatalf("exit: %+v, peak: %+v", exit, exit.ScratchPeak)
	}
	got := exit.ScratchPeak
	if got.Samples == 0 || got.Inodes != 3 || got.Bytes != 8*4096 {
		t.Fatalf("scratch peak: %+v", got)
	}
}

func TestScratchScanBudgetAndPrivacy(t *testing.T) {
	s := spec(t, "")
	if err := os.Mkdir(s.Dirs.Work, 0700); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"first", "second"} {
		if err := os.WriteFile(filepath.Join(s.Dirs.Work, name), nil, 0600); err != nil {
			t.Fatal(err)
		}
	}
	p := &plan{Dirs: s.Dirs}
	got := scanScratch(p, 1, time.Now().Add(time.Second))
	if got.Inodes != 1 || !got.Partial {
		t.Fatalf("budgeted scratch peak: %+v", got)
	}
	p.PrivateData = true
	if got := observeScratch(p)(); got != nil {
		t.Fatalf("private scratch peak: %+v", got)
	}
}
