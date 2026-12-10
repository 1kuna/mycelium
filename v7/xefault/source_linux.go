package xefault

import (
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

//go:embed journal.py
var journal string

func (linuxSource) Follow(ctx context.Context, boot string, ready func(), handle func(Event)) error {
	cmd := exec.CommandContext(ctx, "python3", "-I", "-u", "-c", journal, boot, journalMissed)
	cmd.Env = []string{"PATH=/usr/bin:/bin"}
	pipe, err := cmd.StdoutPipe()
	if err != nil {
		return err
	}
	var stderr strings.Builder
	cmd.Stderr = &stderr
	if err := cmd.Start(); err != nil {
		return err
	}
	err = readJournal(pipe, ready, handle)
	_ = pipe.Close()
	waitErr := cmd.Wait()
	if waitErr != nil && stderr.Len() != 0 {
		waitErr = fmt.Errorf("%w: %s", waitErr, strings.TrimSpace(stderr.String()))
	}
	return errors.Join(err, waitErr)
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
