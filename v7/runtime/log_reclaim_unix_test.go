//go:build darwin || linux

package runtime

import (
	"bytes"
	"io"
	"os"
	"syscall"
	"testing"

	"mycelium/v7/contract"
)

func TestAdoptionReadsUnconfirmedSupervisorLogAfterReclaim(t *testing.T) {
	root := t.TempDir()
	path := logPath(root)
	const block = 64 << 10
	before := bytes.Repeat([]byte("a"), block)
	confirmed := bytes.Repeat([]byte("b"), 2*block)
	unconfirmed := []byte("printed while offline\n")
	if err := os.WriteFile(path, bytes.Join([][]byte{before, confirmed, unconfirmed}, nil), 0o600); err != nil {
		t.Fatal(err)
	}
	p := &process{plan: &plan{Dirs: contract.AttemptDirs{Root: root}, LogStart: block}, gone: make(chan struct{})}
	if err := p.ReclaimLog(int64(len(confirmed))); err != nil {
		t.Fatal(err)
	}
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	prefix, err := io.ReadAll(io.LimitReader(f, block+int64(len(confirmed))))
	f.Close()
	want := append(bytes.Clone(before), make([]byte, len(confirmed))...)
	if err != nil || !bytes.Equal(prefix, want) {
		t.Fatalf("confirmed blocks were not reclaimed, or earlier bytes changed: %v", err)
	}
	close(p.gone)
	var adopted bytes.Buffer
	p.tail(&adopted, block+int64(len(confirmed)))
	if !bytes.Equal(adopted.Bytes(), unconfirmed) {
		t.Fatalf("adopted output: %q", &adopted)
	}
}

func TestOrderedSupervisorDropsOnlyUnstoredBytes(t *testing.T) {
	var live, file bytes.Buffer
	output := &supervisorOutput{spool: refusedSupervisorSpool{}, live: &live}
	if n, err := output.Write([]byte("lost")); n != 0 || err != syscall.ENOSPC {
		t.Fatalf("full spool write = %d, %v", n, err)
	}
	if live.Len() != 0 {
		t.Fatalf("live stream advanced past the adoption file: %q", &live)
	}
	output.spool = &file
	if _, err := output.Write([]byte("again")); err != nil {
		t.Fatal(err)
	}
	want := "\nmycelium: 4 bytes of log output dropped after a write failed\nagain"
	if live.String() != want || file.String() != want {
		t.Fatalf("live %q, adoption file %q", &live, &file)
	}
}
