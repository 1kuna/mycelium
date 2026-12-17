package env

import (
	"context"
	"errors"
	"io"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"syscall"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/localfs"
)

var uvLockTimeout = regexp.MustCompile("Timeout \\([0-9]+s\\) when waiting for lock on `[^`\\n]*` at `([^`\\n]+)`, is another uv process running\\?")

// uv's request chain uses a plain "Caused by" prefix for index resolution
// and a branch marker when it adds a package name to a download error.
var uvRegistryOutage = regexp.MustCompile(`(?m)^[ \t]*(?:Caused by:|[├╰]─▶) HTTP status server error \((?:500|502|503|504) [^)\r\n]+\) for url(?:[ \t(]|\r?$)`)
var uvRequestFailure = regexp.MustCompile(`(?m)^(?:error: Request failed after [0-9]+ retries\r?$|  × Failed to download )`)
var uvRegistryConnectRefused = regexp.MustCompile("(?m)^error: Failed to fetch: `https?://[^`\\r\\n]+`\\r?\\n" +
	`[ \t]+Caused by: error sending request for url \(https?://[^\r\n]+\)\r?\n` +
	`[ \t]+Caused by: client error \(Connect\)\r?\n` +
	`[ \t]+Caused by: tcp connect error\r?\n` +
	`[ \t]+Caused by: Connection refused \(os error [0-9]+\)\r?$`)
var uvRegistryTimeout = regexp.MustCompile(`(?m)^(?:error: |error: Request failed after [0-9]+ (?:retry|retries)\r?\n[ \t]+Caused by: )` +
	"Failed to fetch: `https?://[^`\\r\\n]+`\\r?\\n" +
	`[ \t]+Caused by: error sending request for url \(https?://[^\r\n]+\)\r?\n` +
	`[ \t]+Caused by: operation timed out\r?$`)

func failedUVRegistryRequest(output []byte) bool {
	return uvRequestFailure.Match(output) && uvRegistryOutage.Match(output) || uvRegistryConnectRefused.Match(output)
}

// Keep the same uv operation through a proven registry outage or shared
// cache lock wait. Waiting time does not count as installer progress.
func runInstaller(ctx context.Context, req contract.EnvRequest, uv bool, lockRoot string, env map[string]string, run func(*installerOutput, map[string]string) (contract.AttemptReading, error)) (contract.AttemptReading, installerOutput, error) {
	var output installerOutput
	var attemptStarted time.Time
	execute := func() (contract.AttemptReading, error) {
		attemptStarted = time.Now()
		output.tail = output.tail[:0]
		if req.BuildRunning != nil {
			req.BuildRunning(true)
			defer req.BuildRunning(false)
		}
		return run(&output, env)
	}
	reading, err := execute()
	if !uv {
		return reading, output, err
	}
	released := map[string]bool{}
	registryWait := false
	var readSeconds int64
	defer func() {
		if registryWait && req.BuildRegistryWait != nil {
			req.BuildRegistryWait(false)
		}
	}()
	for IsInstallerExit(err) {
		readTimedOut := uvRegistryTimeout.Match(output.tail)
		outage := readTimedOut || failedUVRegistryRequest(output.tail)
		if ctx.Err() != nil {
			if outage {
				return reading, output, context.Cause(ctx)
			}
			break // retain the completed installer's failure output
		}
		if outage != registryWait && req.BuildRegistryWait != nil {
			req.BuildRegistryWait(outage)
		}
		if outage && !registryWait && req.Logs != nil {
			io.WriteString(req.Logs, "mycelium: waiting for the package registry to recover\n")
		}
		registryWait = outage
		if registryWait {
			elapsed := time.Since(attemptStarted)
			if readTimedOut {
				// The native read cutoff can reject an index that is still
				// preparing a reply. Give this operation a read window longer
				// than the observed wait. uv accepts whole seconds here.
				if readSeconds == 0 {
					retryEnv := make(map[string]string, len(env)+1)
					maps.Copy(retryEnv, env)
					env = retryEnv
				}
				readSeconds = max(readSeconds, int64(elapsed/time.Second)) + 1
				env["UV_HTTP_TIMEOUT"] = strconv.FormatInt(readSeconds, 10)
			}
			// Replay the same uv operation to verify recovery. Pace retries
			// by the last unsuccessful run, with a minimum for fast failures.
			timer := time.NewTimer(max(time.Second, elapsed))
			select {
			case <-ctx.Done():
				timer.Stop()
				return reading, output, context.Cause(ctx)
			case <-timer.C:
			}
		} else {
			if lockRoot == "" {
				break // this installer owns its cache
			}
			match := uvLockTimeout.FindSubmatch(output.tail)
			if match == nil {
				break
			}
			name := uvLockName(lockRoot, string(match[1]), env)
			if name == "" {
				break
			}
			available, waited := waitForUVLock(ctx, lockRoot, name)
			if ctx.Err() != nil && waited {
				return reading, output, context.Cause(ctx)
			}
			if ctx.Err() != nil || !available || released[name] && !waited {
				// A repeat on an already available lock keeps its finding.
				break
			}
			released[name] = true
		}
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
