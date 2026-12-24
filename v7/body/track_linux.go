package body

import (
	"encoding/binary"
	"errors"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"golang.org/x/sys/unix"
)

// writes keeps what the kernel knows of the pages a job has written since its
// last copy: one descriptor for each process, which the freezer hands over
// (deploy/guest-freezer-track.c). Without one, all of a process's memory
// counts as written, so losing them costs time and never a page.
type writes struct {
	sync.Mutex
	theirs *os.File
	have   map[uint32]int
}

func track() (*writes, error) {
	sp, err := unix.Socketpair(unix.AF_UNIX, unix.SOCK_SEQPACKET|unix.SOCK_CLOEXEC, 0)
	if err != nil {
		return nil, err
	}
	t := &writes{theirs: os.NewFile(uintptr(sp[1]), "track"), have: map[uint32]int{}}
	go t.keep(sp[0])
	return t, nil
}

func (t *writes) keep(sk int) {
	b, oob := make([]byte, 8), make([]byte, unix.CmsgSpace(4))
	for last := uint32(0); ; {
		n, on, _, _, err := unix.Recvmsg(sk, b, oob, unix.MSG_CMSG_CLOEXEC)
		if err == unix.EINTR {
			continue
		}
		if err != nil || n == 0 && on == 0 {
			return
		}
		t.Lock()
		if on == 0 {
			last = binary.NativeEndian.Uint32(b)
			t.drop(last)
		} else if ms, err := unix.ParseSocketControlMessage(oob[:on]); err == nil && len(ms) == 1 {
			if fds, err := unix.ParseUnixRights(&ms[0]); err == nil {
				t.have[last] = fds[0]
			}
		}
		t.Unlock()
		_, _ = unix.Write(sk, []byte{1})
	}
}

func (t *writes) drop(pid uint32) {
	if fd, ok := t.have[pid]; ok {
		_ = unix.Close(fd)
		delete(t.have, pid)
	}
}

// forget makes the next copy a whole one.
func (t *writes) forget() {
	t.Lock()
	defer t.Unlock()
	for pid := range t.have {
		t.drop(pid)
	}
}

// hold keeps every process of a group still, or lets them go on. They don't
// notice either.
func hold(group string, on bool) error {
	want := "0"
	if on {
		want = "1"
	}
	if err := os.WriteFile(group+"/cgroup.freeze", []byte(want), 0); err != nil {
		return err
	}
	for wait, end := 50*time.Microsecond, time.Now().Add(10*time.Second); time.Now().Before(end); wait = min(wait*2, 5*time.Millisecond) {
		b, err := os.ReadFile(group + "/cgroup.events")
		if err != nil {
			return err
		}
		if strings.Contains(string(b), "frozen "+want) {
			return nil
		}
		time.Sleep(wait)
	}
	return errors.New("its processes could not be held still")
}

func image(n int) string { return kitDir + "/img/" + strconv.Itoa(n) }
