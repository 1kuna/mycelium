package myce

import (
	"context"
	"debug/macho"
	"errors"
	"log"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"syscall"
	"time"
)

func openFleetRunningImage() (*os.File, error) {
	path, err := os.Executable()
	if err != nil {
		return nil, err
	}
	return os.Open(path)
}

func verifyFleetRunningImage(file *os.File) error {
	return verifyInstallServiceImage(context.Background(), os.Getpid(), file, func(ctx context.Context, path string, args ...string) ([]byte, error) {
		cmd := exec.CommandContext(ctx, path, args...)
		cmd.Env = withoutMyceToken(os.Environ())
		return cmd.Output()
	})
}

func verifyInstallServiceImage(ctx context.Context, pid int, file *os.File, command func(context.Context, string, ...string) ([]byte, error)) error {
	image, err := macho.NewFile(file)
	if err != nil || image.Type != macho.TypeExec {
		return fleetProofImageFormat
	}
	info, err := file.Stat()
	if err != nil {
		return fleetProofImageStat
	}
	stat, ok := info.Sys().(*syscall.Stat_t)
	if !ok {
		return fleetProofImageStat
	}
	// Darwin has no /proc/self/exe. lsof exposes the kernel's mapped text
	// vnodes. Match the retained descriptor, so a swap before opening fails
	// closed and a swap afterwards still hashes the original mapped image.
	// The one-time 5s observation budget bounds a broken OS tool's startup
	// cost; missing evidence withholds fleet support while join can proceed.
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	started := time.Now()
	output, err := command(ctx, "/usr/sbin/lsof", "-b", "-a", "-p", strconv.Itoa(pid), "-d", "txt", "-F", "fDi")
	elapsed := time.Since(started)
	outcome, exitCode := "mapping_mismatch", 0
	defer func() {
		// Only fixed outcomes and numbers belong here. Observer output and
		// errors can include executable paths and other host details.
		log.Printf("event=fleet_mapped_image outcome=%s elapsed_ms=%d exit_code=%d", outcome, elapsed.Milliseconds(), exitCode)
	}()
	if err != nil {
		outcome, exitCode = "command_error", -1
		var exit *exec.ExitError
		switch {
		case ctx.Err() == context.DeadlineExceeded || errors.Is(err, context.DeadlineExceeded):
			outcome = "timeout"
		case ctx.Err() == context.Canceled || errors.Is(err, context.Canceled):
			outcome = "canceled"
		case errors.As(err, &exit):
			outcome, exitCode = "command_exit", exit.ExitCode()
		}
		return fleetProofImageMapping
	}
	var device uint64
	text := false
	for _, line := range strings.Split(string(output), "\n") {
		if len(line) < 2 {
			continue
		}
		switch line[0] {
		case 'f':
			text, device = line[1:] == "txt", 0
		case 'D':
			device, _ = strconv.ParseUint(line[1:], 0, 64)
		case 'i':
			inode, err := strconv.ParseUint(line[1:], 10, 64)
			if err == nil && text && device == uint64(uint32(stat.Dev)) && inode == stat.Ino {
				outcome = "matched"
				return nil
			}
		}
	}
	return fleetProofImageMismatch
}
