package env

import (
	"context"
	"errors"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"regexp"
	"syscall"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/localfs"
)

var uvLockTimeout = regexp.MustCompile("Timeout \\([0-9]+s\\) when waiting for lock on `[^`\\n]*` at `([^`\\n]+)`, is another uv process running\\?")

// uv can exit after waiting on its own lock timeout. Retry the same installer
// step when we can verify that the named lock is available. Leave time spent
// waiting outside the installer progress reported to the queue.
func runInstaller(ctx context.Context, req contract.EnvRequest, uvRoot string, env map[string]string, run func(*installerOutput) (contract.AttemptReading, error)) (contract.AttemptReading, installerOutput, error) {
	var output installerOutput
	execute := func() (contract.AttemptReading, error) {
		output.tail = output.tail[:0]
		if req.BuildRunning != nil {
			req.BuildRunning(true)
			defer req.BuildRunning(false)
		}
		return run(&output)
	}
	reading, err := execute()
	if uvRoot == "" {
		return reading, output, err
	}
	released := map[string]bool{}
	for IsInstallerExit(err) {
		if ctx.Err() != nil {
			break // retain the completed installer's failure output
		}
		match := uvLockTimeout.FindSubmatch(output.tail)
		if match == nil {
			break
		}
		path := string(match[1])
		name := uvLockName(uvRoot, path, env)
		if name == "" {
			break
		}
		available, waited := waitForUVLock(ctx, uvRoot, name)
		if ctx.Err() != nil && waited {
			return reading, output, context.Cause(ctx)
		}
		if ctx.Err() != nil || !available || released[name] && !waited {
			// The same step again reported a timeout on an already
			// available lock. Keep its diagnostic for investigation.
			break
		}
		released[name] = true
		next, nextErr := execute()
		next.CPUSeconds += reading.CPUSeconds
		peaks := maps.Clone(reading.HighWater)
		if peaks == nil {
			peaks = make(map[string]uint64)
		}
		for pool, bytes := range next.HighWater {
			peaks[pool] = max(peaks[pool], bytes)
		}
		next.HighWater = peaks
		reading, err = next, nextErr
	}
	return reading, output, err
}

// Installer text is untrusted. Only examine files under the uv directories
// selected by the worker. The subsequent rooted open also confines symlinks.
func uvLockName(root, path string, env map[string]string) string {
	if !filepath.IsAbs(path) {
		return ""
	}
	root, err := filepath.Abs(root)
	if err != nil {
		return ""
	}
	name, err := filepath.Rel(root, path)
	if err != nil || !filepath.IsLocal(name) || name == "." {
		return ""
	}
	for _, key := range []string{"UV_CACHE_DIR", "UV_PYTHON_INSTALL_DIR", "UV_PROJECT_ENVIRONMENT"} {
		dir := env[key]
		if dir == "" {
			continue
		}
		dir, err := filepath.Abs(dir)
		if err != nil {
			continue
		}
		part, err := filepath.Rel(dir, path)
		if err == nil && filepath.IsLocal(part) && part != "." {
			return name
		}
	}
	return ""
}

func waitForUVLock(ctx context.Context, root, name string) (available, waited bool) {
	dir, err := os.OpenRoot(root)
	if err != nil {
		return false, false
	}
	defer dir.Close()
	for ctx.Err() == nil {
		available, busy := probeUVLock(dir, name)
		if !busy {
			return available, waited
		}
		waited = true
		// Advisory locks have no cancellable blocking call. The timer
		// controls sampling only. Release or cancellation ends the wait.
		timer := time.NewTimer(50 * time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			return false, waited
		case <-timer.C:
		}
	}
	return false, waited
}

func probeUVLock(dir *os.Root, name string) (available, busy bool) {
	f, err := dir.OpenFile(name, os.O_RDONLY|syscall.O_NONBLOCK, 0)
	if err != nil {
		return errors.Is(err, fs.ErrNotExist), false
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil || !info.Mode().IsRegular() {
		return false, false
	}
	err = localfs.TryLock(f)
	return err == nil, localfs.LockBusy(err)
}
