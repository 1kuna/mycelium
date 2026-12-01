package myce

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"
)

// AddLocalExtension publishes first so a frozen-version refusal leaves the local library intact.
func AddLocalExtension(ctx context.Context, root, folder string, publisher *Client) (Extension, []string, error) {
	e, err := ReadExtension(folder)
	if err != nil {
		return e, nil, err
	}
	var registration ExtensionRegistration
	if publisher != nil {
		if err = publisher.Call(ctx, http.MethodPost, "/api/extensions", e, &registration); err != nil {
			return e, nil, err
		}
	}
	return e, registration.Warnings, InstallExtension(root, e)
}

func CheckExtensionFolder(folder, digest string) (Extension, error) {
	e, err := ReadExtension(folder)
	if err != nil {
		return e, err
	}
	if err = StaticCheckExtension(e); err != nil {
		return e, err
	}
	if digest != "" && e.Digest != digest {
		return e, errors.New("digest mismatch")
	}
	return e, nil
}

type InstalledExtensionCheck struct {
	Root, Selector, Digest string
	Target                 ExtensionCheckTarget
	EnvironmentLimit       int64
	Timeout                time.Duration
	Reservation            *ReservationOptions
}

func CheckInstalledExtension(ctx context.Context, c Client, options InstalledExtensionCheck, log io.Writer) ([]ExtensionReport, error) {
	extensions, err := LocalExtensions(options.Root)
	if err != nil {
		return nil, err
	}
	for _, e := range extensions {
		if e.Name+"@"+e.Version != options.Selector {
			continue
		}
		if options.Digest != "" && e.Digest != options.Digest {
			return nil, errors.New("FAIL: digest mismatch")
		}
		target := options.Target
		cache := &EnvironmentCache{Root: target.EnvironmentCache, Limit: options.EnvironmentLimit, Fetch: c.DownloadFile}
		reports, err := checkExtension(ctx, options.Root, e, target.Platform, target.Device, target.Host, log, cache, c, options.Timeout, options.Reservation)
		if err != nil {
			if strings.HasPrefix(err.Error(), "never started: ") {
				return reports, err
			}
			return reports, fmt.Errorf("FAIL check: %w", err)
		}
		for _, report := range reports {
			if !report.Qualified {
				return reports, fmt.Errorf("check %s: %s", options.Selector, report.Reason)
			}
		}
		return reports, nil
	}
	return nil, errors.New("extension not installed")
}

// Qualification reports belong to the root checked; they are not transferred
// to an installed worker. Inspect local configuration even with explicit queue
// credentials, which bypass installed authority resolution.
func ExtensionCheckRootWarning(config, root string) string {
	workerRoot := InstalledExtensionRoot(config)
	if workerRoot == "" {
		return ""
	}
	checkRoot, err := filepath.Abs(root)
	if err != nil || checkRoot == workerRoot {
		return ""
	}
	// Relative paths and symlink aliases to the same directory are safe.
	checkInfo, checkErr := os.Stat(checkRoot)
	workerInfo, workerErr := os.Stat(workerRoot)
	if checkErr == nil && workerErr == nil && os.SameFile(checkInfo, workerInfo) {
		return ""
	}
	return fmt.Sprintf("WARNING: checking extension root %q; installed worker extension root is %q. The live worker is not qualified by this check. Rerun with --root %q to qualify the worker.\n", checkRoot, workerRoot, workerRoot)
}

// Read only local worker settings, without requiring queue credentials for
// offline extension commands. Installed workers use their spool's extensions.
func InstalledExtensionRoot(config string) string {
	c, ok := ReadInstalledWorkerConfig(config)
	if !ok || c.State == "" {
		return ""
	}
	root, _ := filepath.Abs(filepath.Join(c.State, "extensions"))
	return root
}

func ReadInstalledWorkerConfig(config string) (ServiceConfig, bool) {
	if config == "" {
		home, _ := os.UserHomeDir()
		config = filepath.Join(home, ".local", "share", "mycelium", "worker", "config.json")
	}
	c, err := ReadServiceConfig(config)
	return c, err == nil && c.Role == "worker"
}
