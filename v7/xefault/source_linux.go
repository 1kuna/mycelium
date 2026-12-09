package xefault

import (
	"bufio"
	"context"
	_ "embed"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"syscall"
	"time"
)

type linuxSource struct{}

func Local() Source { return linuxSource{} }

func (linuxSource) BootID() (string, error) {
	b, err := os.ReadFile("/proc/sys/kernel/random/boot_id")
	return strings.TrimSpace(string(b)), err
}

func (linuxSource) Follow(ctx context.Context, since time.Time, cursor string, ready func(), handle func(Event)) error {
	// An unprivileged journalctl can return an empty successful read. Verify
	// this account sees the boot's kernel journal before claiming coverage.
	preflight, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	data, err := exec.CommandContext(preflight, "journalctl", "--dmesg", "--boot", "--quiet", "--no-pager", "--lines=1", "--output=cat").Output()
	if err != nil || len(data) == 0 {
		return errors.Join(errors.New("kernel journal unreadable"), err)
	}
	args := []string{"--dmesg", "--boot", "--follow", "--no-pager", "--quiet", "--lines=all",
		"--output=json", "--output-fields=MESSAGE,__CURSOR,__REALTIME_TIMESTAMP", "--grep=" + journalPattern}
	if cursor == "" {
		args = append(args, fmt.Sprintf("--since=@%d.%06d", since.Unix(), since.Nanosecond()/1000))
	} else {
		args = append(args, "--after-cursor="+cursor)
	}
	cmd := exec.CommandContext(ctx, "journalctl", args...)
	pipe, err := cmd.StdoutPipe()
	if err != nil {
		return err
	}
	if err := cmd.Start(); err != nil {
		return err
	}
	ready()
	sc := bufio.NewScanner(pipe)
	for sc.Scan() {
		if e, ok := ParseJournal(sc.Bytes()); ok {
			handle(e)
		}
	}
	_ = pipe.Close()
	return errors.Join(sc.Err(), cmd.Wait())
}

//go:embed compute.py
var compute string

// Check submits one small OpenCL kernel to the GPU at this exact PCI
// address. Keep the child in custody until it exits, even on timeout.
func (linuxSource) Check(ctx context.Context, pci string) error {
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, "python3", "-I", "-c", compute, pci)
	cmd.Env = []string{"PATH=/usr/bin:/bin"}
	cmd.Cancel = func() error { return cmd.Process.Signal(syscall.SIGTERM) }
	if err := cmd.Run(); err != nil {
		return fmt.Errorf("Xe compute check: %w", err)
	}
	return nil
}
