package myce

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
	"testing"
	"time"
)

func TestNativeNamespaceCanceledChildHandshakeCannotExecLate(t *testing.T) {
	dir := t.TempDir()
	if err := syscall.Mkfifo(filepath.Join(dir, "fork-fifo"), 0600); err != nil {
		t.Fatal(err)
	}
	g, main, gate := nativeNamespaceWaiter(t, dir,
		`read gate || exit 125; printf waiting > waiter-ready; read proceed < fork-fifo; exec 5<&0; "$@" <&5 & wait "$!"`,
		nativeNamespaceMemberArgs([]string{"/bin/sh", "-c", `printf late > main-ready`}))
	released := make(chan error, 1)
	go func() {
		g.p.mu.Lock()
		defer g.p.mu.Unlock()
		released <- g.releaseMember(main, gate)
	}()
	awaitFile(t, filepath.Join(dir, "waiter-ready"))
	g.cancel()
	select {
	case err := <-released:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("handshake ignored cancellation: %v", err)
		}
	case <-time.After(testWaitTimeout):
		t.Fatal("canceled handshake did not return")
	}
	gate.Close() // The ordinary launch abort closes its deferred gate writer.
	forkGate, err := os.OpenFile(filepath.Join(dir, "fork-fifo"), os.O_RDWR, 0600)
	if err != nil {
		t.Fatal(err)
	}
	defer forkGate.Close()
	if _, err := forkGate.WriteString("fork\n"); err != nil {
		t.Fatal(err)
	}
	select {
	case <-main.done:
	case <-time.After(testWaitTimeout):
		t.Fatal("late child did not reject the closed exec gate")
	}
	if _, err := os.Stat(filepath.Join(dir, "main-ready")); !os.IsNotExist(err) {
		t.Fatalf("payload ran after handshake cancellation: %v", err)
	}
}

func nativeNamespaceWaiter(t *testing.T, dir, script string, child []string) (*nativeGroup, *nativeMember, *os.File) {
	t.Helper()
	reader, writer, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command("/bin/sh", append([]string{"-c", script, "namespace-waiter"}, child...)...)
	cmd.Dir, cmd.Stdin, cmd.Stdout, cmd.Stderr = dir, reader, os.Stderr, os.Stderr
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	if err := cmd.Start(); err != nil {
		reader.Close()
		writer.Close()
		t.Fatal(err)
	}
	reader.Close()
	birth, err := processBirth(cmd.Process.Pid)
	if err != nil {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
		writer.Close()
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	identity := ID()
	p := &process{job: Job{ID: ID(), Spec: Spec{Needs: ResourceNeeds{Platform: Platform{Required: []string{"cpu"}}}}}}
	main := &nativeMember{Name: "main", PID: cmd.Process.Pid, Birth: birth, cmd: cmd, done: make(chan struct{})}
	g := &nativeGroup{p: p, namespace: &nativeNamespace{pid: 1}, worker: Worker{Clock: RealClock{}}, ctx: ctx, cancel: cancel, dir: dir, identity: identity, supervisor: cmd, members: []*nativeMember{main}, custody: workerState{Identity: identity, Groups: map[int]map[int]string{main.PID: {main.PID: birth}}}}
	p.native = g
	go func() {
		err := cmd.Wait()
		g.p.mu.Lock()
		main.err = err
		main.Exit = observedNativeExit(cmd, time.Now())
		g.p.mu.Unlock()
		close(main.done)
	}()
	t.Cleanup(func() {
		cancel()
		if err := g.cleanupProcesses(writer, false); err != nil {
			t.Error(err)
		}
	})
	return g, main, writer
}
