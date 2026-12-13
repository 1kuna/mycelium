package worker

import (
	"encoding/binary"
	"os"
	"path/filepath"
	"testing"

	"golang.org/x/sys/unix"

	"mycelium/v7/contract"
)

// Observe the real rename and subsequent parent open. The localfs test
// exercises the directory sync itself against a filesystem that rejects it.
func TestReplicatedJournalPublication(t *testing.T) {
	h, _ := replicatedWorker(t)
	fd, err := unix.InotifyInit1(unix.IN_NONBLOCK | unix.IN_CLOEXEC)
	if err != nil {
		t.Fatal(err)
	}
	defer unix.Close(fd)
	dir := filepath.Dir(h.w.handoffPath())
	if _, err := unix.InotifyAddWatch(fd, dir, unix.IN_MOVED_TO|unix.IN_OPEN); err != nil {
		t.Fatal(err)
	}
	if err := h.w.saveHandoff(h.w.session, nil); err != nil {
		t.Fatal(err)
	}
	buf := make([]byte, 4096)
	n, err := unix.Read(fd, buf)
	if err != nil {
		t.Fatal(err)
	}
	renamed := false
	for events := buf[:n]; len(events) >= unix.SizeofInotifyEvent; {
		var event unix.InotifyEvent
		if _, err := binary.Decode(events, binary.NativeEndian, &event); err != nil {
			t.Fatal(err)
		}
		if event.Mask&unix.IN_MOVED_TO != 0 {
			renamed = true
		}
		if renamed && event.Mask&unix.IN_ISDIR != 0 && event.Mask&unix.IN_OPEN != 0 {
			return
		}
		events = events[unix.SizeofInotifyEvent+event.Len:]
	}
	t.Fatal("journal publication skipped the parent after rename")
}

func TestReplicatedJournalSync(t *testing.T) {
	h, api := replicatedWorker(t)
	// The temporary file accepts writes but cannot be synced.
	block := h.w.handoffPath() + ".tmp"
	if err := os.Symlink(os.DevNull, block); err != nil {
		t.Fatal(err)
	}
	h.cycle()
	if len(api.checkins) != 0 {
		t.Fatal("sent handoff without syncing the intent")
	}
	h.cycle()
	h.expectBound(true)
	if err := os.Symlink(os.DevNull, recordPath(h.root, ref1)+".tmp"); err != nil {
		t.Fatal(err)
	}
	api.push(contract.CheckinReply{Directives: []contract.Directive{start(ref1)}})
	h.cycle()
	if !h.phase(ref1, contract.PhaseRefused)() {
		t.Fatal("allowed staging without syncing launch custody")
	}
}
