package myce

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"
)

// Fleet files deliberately accept only literal values, never shell expansion.
func ReadFleetEnvironment(path string) (token, queue string, err error) {
	st, err := os.Stat(path)
	if err != nil {
		return "", "", err
	}
	if !st.Mode().IsRegular() || st.Mode().Perm()&0077 != 0 {
		return "", "", errors.New("fleet EnvironmentFile must be a private regular file (0600)")
	}
	file, err := os.Open(path)
	if err != nil {
		return "", "", err
	}
	defer file.Close()
	scan := bufio.NewScanner(file)
	for scan.Scan() {
		line := strings.TrimSpace(scan.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		key, value, ok := strings.Cut(line, "=")
		key = strings.TrimSpace(key)
		if !ok || (key != "MYCE_TOKEN" && key != "MYCE_QUEUE") {
			return "", "", errors.New("fleet EnvironmentFile accepts only MYCE_TOKEN and MYCE_QUEUE literal assignments")
		}
		value = strings.TrimSpace(value)
		if strings.HasPrefix(value, "'") {
			if len(value) < 2 || !strings.HasSuffix(value, "'") || strings.Contains(value[1:len(value)-1], "'") {
				return "", "", errors.New("invalid fleet EnvironmentFile quoting")
			}
			value = value[1 : len(value)-1]
		} else if strings.HasPrefix(value, `"`) {
			value, err = strconv.Unquote(value)
			if err != nil {
				return "", "", errors.New("invalid fleet EnvironmentFile quoting")
			}
		} else if strings.ContainsAny(value, " \t'\"\\") {
			return "", "", errors.New("quote fleet EnvironmentFile values containing spaces")
		}
		if value == "" || strings.ContainsAny(value, "\x00\n\r") {
			return "", "", errors.New("fleet EnvironmentFile values must be nonempty single-line literals")
		}
		if key == "MYCE_TOKEN" {
			token = value
		} else {
			queue = value
		}
	}
	if err = scan.Err(); err != nil {
		return "", "", errors.New("cannot read fleet EnvironmentFile")
	}
	if token == "" || queue == "" {
		return "", "", errors.New("fleet EnvironmentFile requires MYCE_TOKEN and MYCE_QUEUE")
	}
	u, err := url.Parse(queue)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
		return "", "", errors.New("MYCE_QUEUE must be an HTTP URL without credentials, query or fragment")
	}
	return token, queue, nil
}

type installStorageMode int

const (
	installStorageWrite installStorageMode = iota
	installStorageProbe
	installStoragePreview
	installStoragePreserveNAS installStorageMode = 4
)

func (c ServiceConfig) installStorageMode(mode installStorageMode, previous ServiceConfig) installStorageMode {
	if c.PreservesWorkerStorage(previous) {
		mode |= installStoragePreserveNAS
	}
	return mode
}

func prepareInstallNASMode(ctx context.Context, c ServiceConfig, command func(context.Context, string, ...string) ([]byte, error), mode installStorageMode) (result error) {
	fs := onboardingStorageFS{lstat: os.Lstat, mkdir: os.Mkdir, probeContext: probeNASDirectoryContext}
	return prepareInstallNASFS(ctx, c, command, mode, fs, false)
}

func prepareInstallNASFS(ctx context.Context, c ServiceConfig, command func(context.Context, string, ...string) ([]byte, error), mode installStorageMode, fs onboardingStorageFS, useMountedStorage bool) error {
	fs.allowMissingNAS = mode&installStoragePreserveNAS != 0
	mode &^= installStoragePreserveNAS
	fs.removeCreated = mode == installStorageProbe
	fs.readOnly = mode == installStoragePreview
	if useMountedStorage || fs.allowMissingNAS || c.RequireMountedNAS || c.Role == "worker" && c.Detection.Platform != "fake" {
		_, err := prepareOnboardingStorageFS(ctx, c, false, command, fs)
		return err
	}
	started := time.Now()
	ioCtx, abort := context.WithCancelCause(ctx)
	defer abort(nil)
	_, err := onboardingNASIO.runContext(ioCtx, c.NAS, func() (bool, error) {
		return false, prepareInstallLocalNAS(ioCtx, abort, c, mode)
	})
	return storageCheckError("nas", "filesystem", time.Since(started), err)
}

func prepareInstallLocalNAS(ctx context.Context, abort context.CancelCauseFunc, c ServiceConfig, mode installStorageMode) (result error) {
	root, operation := "", "filesystem"
	started := time.Now()
	defer func() { result = storageCheckError(root, operation, time.Since(started), result) }()
	// Refuse symlinks so creation and probes cannot escape the Mycelium namespace.
	for i, dir := range []string{c.NAS, filepath.Join(c.NAS, "mycelium"), filepath.Join(c.NAS, "mycelium", "checkpoints"), filepath.Join(c.NAS, "mycelium", "models"), filepath.Join(c.NAS, "mycelium", "environments")} {
		root, operation = []string{"nas", "nas", "checkpoint", "model", "environment"}[i], "lstat"
		started = time.Now()
		ctx := storageRootContext(ctx, root)
		st, err := onboardingFSOperation(ctx, abort, func() (os.FileInfo, error) { return os.Lstat(dir) }, "lstat")
		if errors.Is(err, os.ErrNotExist) {
			if mode == installStoragePreview {
				continue
			}
			operation = "mkdir"
			created := false
			if mode == installStorageProbe {
				defer func(path, root string) {
					if !created {
						return
					}
					started := time.Now()
					cleanup, cancel := context.WithCancelCause(context.WithoutCancel(ctx))
					err := onboardingFSError(cleanup, func(err error) { abort(err); cancel(err) }, func() error { return removeCreatedProbeDir(path) }, "remove")
					cancel(nil)
					result = errors.Join(result, storageCheckError(root, "remove", time.Since(started), err))
				}(dir, root)
			}
			if err = onboardingFSError(ctx, abort, func() error {
				err := os.Mkdir(dir, 0700)
				created = err == nil
				return err
			}, "mkdir"); err != nil {
				return err
			}
		} else if err != nil {
			return err
		} else if !st.IsDir() || st.Mode()&os.ModeSymlink != 0 {
			return preflightError("nas_root_invalid", "storage", "NAS namespace must contain real directories, not symlinks")
		}
	}
	if mode == installStoragePreview {
		return nil
	}
	for _, name := range []string{"checkpoints", "models", "environments"} {
		dir := filepath.Join(c.NAS, "mycelium", name)
		root = map[string]string{"checkpoints": "checkpoint", "models": "model", "environments": "environment"}[name]
		probeCtx := storageRootContext(ctx, root)
		ops := storageProbeOps{
			open: func(path string) (*os.File, error) {
				return onboardingFSOperation(probeCtx, abort, func() (*os.File, error) { return openStorageProbe(path) }, "open")
			},
			run: func(operation string, fn func() error) error {
				return onboardingFSError(probeCtx, abort, fn, operation)
			},
			report: func() {},
		}
		if err := probeStorageRename(storageProbePath(dir, ".myce-install-probe-", "install"), ops); err != nil {
			return err
		}
	}
	return nil
}

func InstallConfigDiff(old, new ServiceConfig) string {
	old.Force, new.Force = false, false
	a, _ := json.Marshal(old)
	b, _ := json.Marshal(new)
	var before, after map[string]json.RawMessage
	json.Unmarshal(a, &before)
	json.Unmarshal(b, &after)
	keys := map[string]bool{}
	for key := range before {
		keys[key] = true
	}
	for key := range after {
		keys[key] = true
	}
	fields := make([]string, 0, len(keys))
	for key := range keys {
		fields = append(fields, key)
	}
	sort.Strings(fields)
	out := []string{}
	for _, key := range fields {
		if string(before[key]) != string(after[key]) {
			out = append(out, key+": changed")
		}
	}
	return strings.Join(out, "\n")
}

func (c ServiceConfig) ValidateInstall() error {
	if _, err := deviceAllowance(c.Device); err != nil {
		return err
	}
	for _, setting := range runtimeSettings() {
		if setting.validate != nil {
			if err := setting.validate(c); err != nil {
				name := setting.Flag
				if name == "" {
					name = setting.Field
				}
				return fmt.Errorf("%s: %w", name, err)
			}
		}
	}
	return nil
}

func validateInstallQuota(value string) error {
	if value == "" {
		return nil // systemd: no CPU bandwidth limit
	}
	quota, err := strconv.ParseFloat(strings.TrimSuffix(value, "%"), 64)
	if err != nil || !strings.HasSuffix(value, "%") || quota <= 0 || math.IsNaN(quota) || math.IsInf(quota, 0) {
		return errors.New("cpu-quota must be a positive percentage")
	}
	return nil
}
func validateInstallLimit(value string, memory bool) error {
	if value == "infinity" {
		return nil
	}
	digits := value
	if memory {
		digits = strings.TrimRight(value, "KMGTPE")
	}
	n, err := strconv.ParseUint(digits, 10, 64)
	if err != nil || n == 0 || (memory && len(value)-len(digits) > 1) {
		return errors.New("limit must be positive, with an optional memory suffix, or infinity")
	}
	return nil
}
