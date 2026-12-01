package myce

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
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
