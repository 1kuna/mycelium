package install

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
	"time"

	"golang.org/x/mod/semver"

	"mycelium/v7/localfs"
)

// Build is one release of myce for this machine.
type Build struct {
	Version, SHA256 string
	Fetch           func(ctx context.Context, path string) error // writes the verified build to path
	Check           func(ctx context.Context, path string) error // checks startup without changing the installation
}

var (
	errNewerInstalled = errors.New("a newer release is installed")
	errStartupCheck   = errors.New("release did not pass its startup check")
)

// Ensure makes the myce at exe build b. Every role on a machine and its CLI
// share that file, so this is the only code that replaces it: one caller at a
// time, never with an older release, and only with a build that runs here and
// reports the release it was published as. commit records the decision between
// those checks and the rename; its error leaves the file as it was. A process
// killed at any point leaves a whole executable at exe.
func Ensure(ctx context.Context, exe string, b Build, commit func() error) error {
	lock, err := os.OpenFile(exe+".lock", os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return err
	}
	defer lock.Close()
	if err := localfs.TryLock(lock); err != nil {
		return fmt.Errorf("another install or upgrade is replacing %s: %w", exe, err)
	}
	sum, _, err := fileSum(exe)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	released := semver.IsValid(b.Version) // a development build has no order
	next := exe
	if sum != b.SHA256 {
		// An installed file that can't run has no version, so anything replaces it.
		if released && sum != "" {
			if v, err := ReportedVersion(ctx, exe); err == nil && semver.Compare(v, b.Version) > 0 {
				return fmt.Errorf("%w: %s has %s, not %s", errNewerInstalled, exe, v, b.Version)
			}
		}
		next = exe + ".next"
		defer os.Remove(next)
		if err := b.Fetch(ctx, next); err != nil {
			return err
		}
		if err := os.Chmod(next, 0o755); err != nil {
			return err
		}
		if err := keepSigningIdentifier(exe, next); err != nil {
			return err
		}
	}
	if released {
		// A file that reports another version would be restarted into forever.
		v, err := reportBuild(ctx, next)
		if err != nil {
			return fmt.Errorf("release %s does not run here: %w", b.Version, err)
		}
		if v.Version != b.Version {
			return fmt.Errorf("release %s reports version %s", b.Version, v.Version)
		}
		if v.StartupCheck == "1" && b.Check != nil {
			if err := b.Check(ctx, next); err != nil {
				return fmt.Errorf("%w: %w", errStartupCheck, err)
			}
		}
	}
	if commit != nil {
		if err := commit(); err != nil {
			return err
		}
	}
	if next == exe {
		return nil
	}
	// Reach the disk before the rename does: a power cut must not leave the
	// machine with an empty executable.
	f, err := os.Open(next)
	if err != nil {
		return err
	}
	if err := errors.Join(f.Sync(), f.Close()); err != nil {
		return err
	}
	return localfs.RenameDurable(next, exe)
}

// ReportedVersion runs the myce at path, which reads no configuration and
// contacts nothing to answer.
func ReportedVersion(ctx context.Context, path string) (string, error) {
	v, err := reportBuild(ctx, path)
	return v.Version, err
}

type buildReport struct {
	Version      string `json:"version"`
	StartupCheck string `json:"startup_check"`
}

func reportBuild(ctx context.Context, path string) (v buildReport, err error) {
	for {
		out, err := exec.CommandContext(ctx, path, "version").Output()
		if errors.Is(err, syscall.ETXTBSY) {
			// A child another goroutine just forked still holds the write
			// descriptor until its own exec.
			select {
			case <-ctx.Done():
				return v, ctx.Err()
			case <-time.After(10 * time.Millisecond):
				continue
			}
		}
		if err != nil {
			return v, err
		}
		err = json.Unmarshal(out, &v)
		return v, err
	}
}

// ensureSelf puts this executable at dest.
func ensureSelf(ctx context.Context, dest string) error {
	self, err := os.Executable()
	if err != nil {
		return err
	}
	sum, _, err := fileSum(self)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(dest), 0o700); err != nil {
		return err
	}
	return Ensure(ctx, dest, Build{Version: Version, SHA256: sum, Fetch: func(_ context.Context, path string) error {
		in, err := os.Open(self)
		if err != nil {
			return err
		}
		defer in.Close()
		out, err := os.OpenFile(path, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o755)
		if err != nil {
			return err
		}
		_, err = io.Copy(out, in)
		return errors.Join(err, out.Close())
	}}, nil)
}
