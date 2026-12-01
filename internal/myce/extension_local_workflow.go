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
func extensionCheckRootWarning(workerRoot, root string) string {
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

func ReadInstalledWorkerConfig(config string) (ServiceConfig, bool) {
	if config == "" {
		home, _ := os.UserHomeDir()
		config = filepath.Join(home, ".local", "share", "mycelium", "worker", "config.json")
	}
	c, err := ReadServiceConfig(config)
	return c, err == nil && c.Role == "worker"
}

// LocalExtensionSession keeps the library root and the installed worker's
// identity together for a single operation.
type LocalExtensionSession struct {
	Root         string
	worker       ServiceConfig
	installed    bool
	explicitRoot bool
}

func OpenLocalExtensionSession(config, root, requestedHost string, explicitRoot, runtimeCheck bool) (LocalExtensionSession, error) {
	session := LocalExtensionSession{Root: root, explicitRoot: explicitRoot}
	if explicitRoot && !runtimeCheck {
		return session, nil
	}
	session.worker, session.installed = ReadInstalledWorkerConfig(config)
	if runtimeCheck && requestedHost != "" && (!session.installed || requestedHost != session.worker.HostID) {
		return LocalExtensionSession{}, fmt.Errorf("runtime checks execute on the target host %q: run myce extension check there as the installation owner, or submit the useful job so the queue runs native qualification", requestedHost)
	}
	if !explicitRoot {
		if installedRoot := session.installedRoot(); installedRoot != "" {
			session.Root = installedRoot
		}
	}
	return session, nil
}

func (s LocalExtensionSession) installedRoot() string {
	if !s.installed || s.worker.State == "" {
		return ""
	}
	root, _ := filepath.Abs(filepath.Join(s.worker.State, "extensions"))
	return root
}

func (s LocalExtensionSession) CheckTarget(ctx context.Context, client Client, host, platform, device, cache string, notice io.Writer) (ExtensionCheckTarget, error) {
	if s.installed {
		if host == "" {
			host = s.worker.HostID
		}
		if cache == "" {
			cache = s.worker.EnvironmentCache
		}
		if platform == "" || platform != "cpu" && device == "" {
			return ExtensionCheckTarget{}, errors.New("runtime check requires --gpu and (for GPUs) --device on an installed worker")
		}
	}
	if s.explicitRoot {
		fmt.Fprint(notice, extensionCheckRootWarning(s.installedRoot(), s.Root))
	}
	return ResolveExtensionCheckTarget(ctx, client, host, platform, device, cache)
}

type LocalExtensionInventory struct {
	Extensions []Extension
	Reports    []ExtensionReport
}

func (s LocalExtensionSession) Inventory(ctx context.Context, platform, device string) (LocalExtensionInventory, error) {
	extensions, err := LocalExtensions(s.Root)
	if err != nil {
		return LocalExtensionInventory{}, err
	}
	if platform == "" {
		for i := range extensions {
			extensions[i].Files = nil
		}
		return LocalExtensionInventory{Extensions: extensions}, nil
	}
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	fingerprint, _ := ExtensionFingerprint(ctx, platform, device)
	cancel()
	return LocalExtensionInventory{Reports: LocalExtensionReports(s.Root, platform, fingerprint)}, nil
}
