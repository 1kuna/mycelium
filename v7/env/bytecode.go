package env

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"

	"mycelium/v7/contract"
)

// Ordinary shared environments are read-only to jobs. Populate bytecode
// before publication, while the installer can still write to the prefix.
// Isolated Python images already have their own compilation step.
func (c *Cache) preparePythonBytecode(ctx context.Context, dir string, env map[string]string, req contract.EnvRequest, m *marker, logs io.Writer) error {
	var prefix string
	switch {
	case m.Activation["VIRTUAL_ENV"] != "":
		prefix = filepath.Join(dir, m.Activation["VIRTUAL_ENV"])
	case strings.HasPrefix(m.Variables["CONDA_PREFIX"], rootPlaceholder+string(filepath.Separator)):
		prefix = m.env(dir)["CONDA_PREFIX"]
	default:
		return nil
	}

	python := filepath.Join(prefix, "bin", "python")
	pattern := filepath.Join(prefix, "lib", "python*", "site-packages")
	if runtime.GOOS == "windows" {
		python = filepath.Join(prefix, "python.exe")
		if m.Activation["VIRTUAL_ENV"] != "" {
			python = filepath.Join(prefix, "Scripts", "python.exe")
		}
		pattern = filepath.Join(prefix, "Lib", "site-packages")
	}
	sites, _ := filepath.Glob(pattern)
	sites = slices.DeleteFunc(sites, func(site string) bool {
		entries, _ := os.ReadDir(site)
		return len(entries) == 0
	})
	if len(sites) == 0 || !exists(python) {
		return nil
	}
	// -S skips .pth hooks and -B keeps the compiler from writing to the
	// interpreter's own standard library. compileall keeps current .pyc files.
	argv := append([]string{python, "-I", "-S", "-B", "-m", "compileall", "-q"}, sites...)
	reading, _, err := runInstaller(ctx, req, false, "", env, func(output *installerOutput, env map[string]string) (contract.AttemptReading, error) {
		return c.exec(ctx, argv, dir, env, nil, nil, false, req, req.BackgroundRAM, output, filepath.Join(dir, stepFile), nil, "", contract.OverlayMain)
	})
	m.PeakBytes = max(m.PeakBytes, reading.HighWater["ram"])
	m.CPUSeconds += reading.CPUSeconds
	// Some packages ship source for other Python versions. Keep what
	// compiled successfully and publish the otherwise usable install.
	var refused *contract.CauseError
	if ctx.Err() != nil || errors.Is(err, errBuildStepStillRunning) ||
		errors.As(err, &refused) && refused.Cause.Code == contract.CauseContactLost {
		return errors.Join(err, ctx.Err())
	}
	if err != nil {
		fmt.Fprintf(logs, "environment %s: some Python packages could not be compiled: %v\n", short(m.Key), err)
	}
	return nil
}
