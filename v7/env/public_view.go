package env

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"slices"

	"mycelium/v7/contract"
	"mycelium/v7/localfs"
)

// viewUnavailable carries a consumer-facing reason without exposing build
// errors, lock contents or worker paths in job status.
type viewUnavailable string

func (e viewUnavailable) Error() string { return string(e) }

func (e viewUnavailable) Unwrap() error { return contract.ErrPublicViewUnavailable }

func WheelImageReason(err error) string {
	var unavailable viewUnavailable
	switch {
	case errors.As(err, &unavailable):
		return string(unavailable)
	case errors.Is(err, contract.ErrPublicEnvironment):
		return "the lock did not resolve entirely to verified wheels from approved sources"
	case errors.Is(err, contract.ErrPublicEnvironmentBuild):
		return "verified wheel preparation failed. Check the attempt log"
	case errors.Is(err, contract.ErrPublicViewUnavailable):
		return "the worker could not create a copy-on-write environment view"
	}
	return ""
}

type viewStorage struct {
	root, volume string
	flags        uint64
	dir          os.FileInfo
}

func wheelViewStorage(roots []string) ([]viewStorage, error) {
	storage := make([]viewStorage, 0, len(roots))
	for _, root := range roots {
		dir, err := os.Stat(root)
		if err != nil {
			return nil, err
		}
		volume, flags, err := localfs.VolumeState(root)
		if err != nil {
			return nil, err
		}
		storage = append(storage, viewStorage{root: root, volume: volume, flags: flags, dir: dir})
	}
	return storage, nil
}

func sameViewStorage(a, b viewStorage) bool {
	return a.root == b.root && a.volume == b.volume && a.flags == b.flags &&
		os.SameFile(a.dir, b.dir) && a.dir.Mode() == b.dir.Mode()
}

// ProbeWheelViews verifies copy-on-write on both cache scopes and the attempt
// volume. Only a successful proof on the same storage can be reused.
// Invalidate withdraws the old proof before trying changed storage.
func (c *Cache) ProbeWheelViews(ctx context.Context, viewRoot string, invalidate func()) error {
	c.viewMu.Lock()
	defer c.viewMu.Unlock()

	roots := []string{filepath.Join(c.public.root, publicBuilds), filepath.Join(c.project.root, publicBuilds), filepath.Dir(viewRoot)}
	storage, err := wheelViewStorage(roots)
	if err == nil && slices.EqualFunc(storage, c.viewStorage, sameViewStorage) {
		return ctx.Err()
	}
	if c.viewStorage != nil {
		c.viewStorage = nil
		invalidate()
	}
	if err != nil {
		for _, root := range roots {
			if err := os.MkdirAll(root, 0700); err != nil {
				return err
			}
		}
		storage, err = wheelViewStorage(roots)
		if err != nil {
			return err
		}
	}
	req := contract.EnvRequest{ViewRoot: viewRoot, Isolation: "sandboxed"}
	for _, cache := range []*Cache{c.public, c.project} {
		if err := cache.probeView(ctx, req); err != nil {
			return err
		}
	}
	current, err := wheelViewStorage(roots)
	if err != nil {
		return err
	}
	if !slices.EqualFunc(storage, current, sameViewStorage) {
		return errors.New("storage changed while proving wheel image support")
	}
	c.viewStorage = current
	return nil
}

// ProbeImageAttachment repeats, after a launch could not attach an image,
// what that launch needed: on Linux a protected copy inside the sandbox, then
// fresh views on every volume.
func (c *Cache) ProbeImageAttachment(ctx context.Context, viewRoot, copyRoot string) error {
	if copyRoot != "" {
		if err := c.project.probeImageCopy(ctx, viewRoot, copyRoot); err != nil {
			return err
		}
	}
	c.viewMu.Lock()
	c.viewStorage = nil
	c.viewMu.Unlock()
	return c.ProbeWheelViews(ctx, viewRoot, func() {})
}

func (c *Cache) probeImageCopy(ctx context.Context, viewRoot, copyRoot string) (err error) {
	builds := filepath.Join(c.root, publicBuilds)
	if err := errors.Join(os.MkdirAll(builds, 0700), os.MkdirAll(filepath.Dir(viewRoot), 0700)); err != nil {
		return err
	}
	source, err := os.MkdirTemp(builds, ".view-probe-")
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, os.RemoveAll(source)) }()
	if err := os.WriteFile(filepath.Join(source, "sample"), []byte{0}, 0600); err != nil {
		return err
	}
	work, err := os.MkdirTemp(filepath.Dir(viewRoot), ".view-probe-")
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, os.RemoveAll(work)) }()
	view := filepath.Join(work, "main")
	remove := func() error { return os.RemoveAll(copyRoot) }
	act, err := c.copyLaunchImage(ctx, source, contract.EnvRequest{ViewRoot: view, ImageCopyRoot: copyRoot, ResetImageCopies: remove}, marker{})
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, remove()) }()
	_, err = c.exec(ctx, []string{"/bin/sh", "-c", `test -f "$1"`, "probe", filepath.Join(act.Dir, "sample")}, work, map[string]string{},
		nil, nil, false, contract.EnvRequest{}, 0, io.Discard, "", &act, view, contract.OverlaySetup)
	return err
}

// ViewProbe carries only the storage and isolation needed to test a view.
// A disposable probe never needs the job's recipe, credentials or callbacks.
type ViewProbe struct {
	CacheRoot, ViewRoot, ViewLeaseRoot, Isolation string
}

func (p ViewProbe) Run(ctx context.Context, runner contract.Runner) error {
	c := newCacheAt(p.CacheRoot, nil, runner, contract.SystemClock{})
	return c.probeView(ctx, contract.EnvRequest{
		ViewRoot: p.ViewRoot, ViewLeaseRoot: p.ViewLeaseRoot, Isolation: p.Isolation,
	})
}

// probeView checks both volumes before starting a cold build. The sample
// file forces Linux's reflink probe to exercise a real file.
func (c *Cache) probeView(ctx context.Context, req contract.EnvRequest) (err error) {
	if tools := c.buildTools; tools != nil && tools.DevViewProbe != nil {
		return tools.DevViewProbe(ctx, ViewProbe{c.root, req.ViewRoot, req.ViewLeaseRoot, req.Isolation})
	}
	probes := filepath.Join(c.root, publicBuilds)
	if err := os.MkdirAll(probes, 0700); err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(req.ViewRoot), 0700); err != nil {
		return err
	}
	source, err := os.MkdirTemp(probes, ".view-probe-")
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, os.RemoveAll(source)) }()
	if err := os.WriteFile(filepath.Join(source, "sample"), []byte{0}, 0600); err != nil {
		return err
	}
	probe, err := os.MkdirTemp(filepath.Dir(req.ViewRoot), ".view-probe-")
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, os.Remove(probe)) }()
	req.ViewRoot = filepath.Join(probe, "view")
	_, overlay, err := c.makeView(ctx, source, req)
	if overlay != nil {
		overlay.Close()
	}
	if cleanupErr := removePartialView(req.ViewRoot); cleanupErr != nil {
		return errors.Join(err, fmt.Errorf("remove environment probe: %w", cleanupErr))
	}
	return err
}

func (c *Cache) makeView(ctx context.Context, source string, req contract.EnvRequest) (string, *contract.EnvironmentOverlay, error) {
	dest := req.ViewRoot
	method := c.cloneTree(ctx, source, dest)
	if err := ctx.Err(); err != nil {
		return "", nil, err
	}
	if method != "" {
		return method, nil, nil
	}
	// A failed reflink may leave a partial tree. Overlay owns a fresh
	// upper and work directory at this path.
	if err := os.RemoveAll(dest); err != nil {
		return "", nil, err
	}
	if runner, ok := c.run.(interface {
		PrepareOverlay(context.Context, *contract.EnvironmentOverlay, string, string) error
	}); ok {
		view := contract.EnvironmentOverlay{Image: source, Root: dest}
		err := runner.PrepareOverlay(ctx, &view, req.ViewLeaseRoot, req.Isolation)
		if err := ctx.Err(); err != nil {
			view.Close()
			return "", nil, err
		}
		if err != nil {
			return "", nil, errors.Join(contract.ErrPublicViewUnavailable, err)
		}
		return "overlayfs", &view, nil
	}
	return "", nil, contract.ErrPublicViewUnavailable
}

func (c *Cache) privateView(ctx context.Context, source string, req contract.EnvRequest, m marker) (_ contract.Activation, err error) {
	start := c.clock.Now()
	dest := req.ViewRoot
	if err := os.MkdirAll(filepath.Dir(dest), 0700); err != nil {
		return contract.Activation{}, errors.Join(contract.ErrPublicViewUnavailable, err)
	}
	if _, err := os.Lstat(dest); !errors.Is(err, fs.ErrNotExist) {
		return contract.Activation{}, fmt.Errorf("%w: attempt environment path already exists or is inaccessible", contract.ErrPublicViewUnavailable)
	}
	var overlay *contract.EnvironmentOverlay
	defer func() {
		if err != nil {
			if overlay != nil {
				overlay.Close()
			}
			if cleanupErr := removePartialView(dest); cleanupErr != nil {
				err = errors.Join(err, fmt.Errorf("remove incomplete environment view: %w", cleanupErr))
			}
		}
	}()
	method, overlay, err := c.makeView(ctx, source, req)
	if stopped := ctx.Err(); stopped != nil {
		return contract.Activation{}, stopped
	}
	if err != nil {
		return contract.Activation{}, errors.Join(contract.ErrPublicViewUnavailable, err)
	}
	activationRoot := dest
	if overlay != nil {
		activationRoot = overlay.Image // mounted over the image, whose home is right
	} else if err := setImageHome(dest, dest); err != nil {
		return contract.Activation{}, errors.Join(contract.ErrPublicViewUnavailable, err)
	}
	act := activation(activationRoot, m)
	act.View = &contract.EnvironmentView{Method: method, Duration: c.clock.Now().Sub(start)}
	act.Overlay = overlay
	return act, nil
}

// LaunchFallbackFailure reports an infrastructure failure at the fallback
// boundary. The public reason also withdraws the worker's view capability.
func LaunchFallbackFailure(err error, reason string, withdraw func(string)) error {
	if err == nil {
		return nil
	}
	if withdraw != nil {
		withdraw(reason)
	}
	return &contract.CauseError{Cause: contract.Cause{
		Operation: "environment", Class: "host", Code: contract.CauseEnvironmentNotReady,
		DetailCode: contract.EnvironmentViewWithdrawn, Reason: reason,
	}, Err: err}
}

const ImageCopyUnavailableReason = "the worker could not verify access to the protected environment copy"

// An authored wheel lock cannot go through the ordinary installer. Keep the
// launch copy under the existing cache mask throughout copying and execution.
func (c *Cache) copyLaunchImage(ctx context.Context, source string, req contract.EnvRequest, m marker) (_ contract.Activation, err error) {
	if err := ctx.Err(); err != nil {
		return contract.Activation{}, err
	}
	defer func() {
		if ctx.Err() == nil {
			err = LaunchFallbackFailure(err, "the worker could not prepare a protected environment copy", req.ViewFailed)
		}
	}()
	parent := filepath.Join(ProjectWheelCache(filepath.Dir(c.root)), contract.ImageCopiesDir)
	if req.ImageCopyRoot == "" || filepath.Dir(req.ImageCopyRoot) != parent {
		return contract.Activation{}, errors.New("the worker has no protected location for an environment copy")
	}
	if err := ensureCopyDirectory(parent); err != nil {
		return contract.Activation{}, err
	}
	if req.ResetImageCopies != nil {
		if err := req.ResetImageCopies(); err != nil {
			return contract.Activation{}, fmt.Errorf("clear previous environment copies: %w", err)
		}
	}
	if err := ensureCopyDirectory(req.ImageCopyRoot); err != nil {
		return contract.Activation{}, err
	}
	dest := filepath.Join(req.ImageCopyRoot, filepath.Base(req.ViewRoot))
	if c.sweep != nil {
		block, err := localfs.AllocationBlockSize(parent)
		if err != nil {
			return contract.Activation{}, err
		}
		bytes, err := launchCopyBytes(ctx, source, block)
		if err != nil {
			return contract.Activation{}, err
		}
		hold, err := c.sweep.Reserve(ctx, contract.DiskWrite{Path: dest, Bytes: bytes})
		if err != nil {
			return contract.Activation{}, err
		}
		defer hold.Release()
	}
	if err := os.Mkdir(dest, 0700); err != nil {
		return contract.Activation{}, err
	}
	defer func() {
		if err != nil {
			err = errors.Join(err, removePartialView(dest))
		}
	}()
	if err := os.CopyFS(dest, os.DirFS(source)); err != nil {
		return contract.Activation{}, err
	}
	if err := setImageHome(dest, dest); err != nil {
		return contract.Activation{}, err
	}
	act := activation(dest, m)
	act.ImageCopies = []string{dest}
	return act, ctx.Err()
}

func ensureCopyDirectory(dir string) error {
	if err := os.MkdirAll(dir, 0700); err != nil {
		return err
	}
	info, err := os.Lstat(dir)
	if err != nil {
		return err
	}
	if !info.IsDir() {
		return fmt.Errorf("protected environment copy directory is not a real directory: %s", dir)
	}
	return nil
}

func launchCopyBytes(ctx context.Context, source string, block uint64) (uint64, error) {
	// Round each entry to the destination's block size because CopyFS
	// writes logical bytes, including any sparse or compressed data.
	// Budget a further block per entry for metadata, plus the attempt directory.
	if block == 0 {
		return 0, errors.New("could not determine allocation block size for the launch copy")
	}
	total := block
	err := filepath.WalkDir(source, func(_ string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		info, err := entry.Info()
		if err != nil {
			return err
		}
		size := uint64(info.Size())
		blocks := 1 + size/block
		if size%block != 0 {
			blocks++
		}
		if blocks > (^uint64(0)-total)/block {
			return errors.New("launch copy size exceeds the disk accounting limit")
		}
		total += blocks * block
		return nil
	})
	return total, err
}

// The kernel's work directory and volatile marker can be mode 000.
func removePartialView(dest string) error {
	if err := filepath.WalkDir(filepath.Join(dest, "work"), func(path string, entry fs.DirEntry, err error) error {
		if errors.Is(err, fs.ErrNotExist) {
			return nil
		}
		if err == nil && entry.IsDir() {
			return os.Chmod(path, 0700)
		}
		return err
	}); err != nil {
		return err
	}
	return os.RemoveAll(dest)
}

// uv makes the launchers of a relocatable environment relative, so a finished
// image runs from any directory. Point the files that still name the build
// directory at the fixed imageRoot instead. A launcher a package wrote for the
// build directory can never run from the published image, so refuse it.
// The image can already be a copy of the tree at built.
func forgetBuildPath(image, built string) error {
	resolved, err := filepath.EvalSymlinks(built)
	if err != nil {
		return err
	}
	rewrite := func(path, suffix string) error {
		b, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		neutral := bytes.ReplaceAll(bytes.ReplaceAll(b, []byte(resolved), []byte(imageRoot)), []byte(built), []byte(imageRoot))
		if bytes.Equal(b, neutral) {
			return nil
		}
		return os.WriteFile(path, append(neutral, suffix...), 0)
	}
	venv := filepath.Join(image, "venv")
	// setImageHome names the real base wherever the image goes.
	if err := rewrite(filepath.Join(venv, "pyvenv.cfg"), ""); err != nil {
		return err
	}
	configs, err := filepath.Glob(filepath.Join(image, "python", "*", "lib", "python*", "_sysconfigdata_*.py"))
	if err != nil {
		return err
	}
	for _, config := range configs {
		// Jobs that compile extensions read their include and library
		// directories here. Resolve them where the interpreter runs.
		installation := filepath.Join(imageRoot, "python", filepath.Base(filepath.Dir(filepath.Dir(filepath.Dir(config)))))
		if err := rewrite(config, fmt.Sprintf(sysconfigRebase, installation)); err != nil {
			return err
		}
	}
	bin := filepath.Join(venv, "bin")
	// uv can't make the csh activation script relative.
	if err := os.Remove(filepath.Join(bin, "activate.csh")); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	entries, err := os.ReadDir(bin)
	if err != nil {
		return err
	}
	for _, entry := range entries {
		if !entry.Type().IsRegular() {
			continue
		}
		b, err := os.ReadFile(filepath.Join(bin, entry.Name()))
		if err != nil {
			return err
		}
		if bytes.HasPrefix(b, []byte("#!")) && (bytes.Contains(b, []byte(built)) || bytes.Contains(b, []byte(resolved))) {
			return fmt.Errorf("script %q names the directory it was built in and can't run from the finished environment; have its package write a relative path or a Python entry point", entry.Name())
		}
	}
	return nil
}

// imageHome matches the directory of the managed interpreter in pyvenv.cfg.
var imageHome = regexp.MustCompile(`(?m)^home = .*(/python/[^/\n]+/bin)$`)

func rehome(cfg []byte, root string) []byte {
	return imageHome.ReplaceAllFunc(cfg, func(line []byte) []byte {
		return slices.Concat([]byte("home = "), []byte(root), imageHome.FindSubmatch(line)[1])
	})
}

// setImageHome points the environment in tree at the interpreter it carries,
// for use at root. Many Python releases don't start when home is missing,
// and a job's own "python -m venv" needs it on others. It is the only path in
// an image, and imageTree leaves it out.
func setImageHome(tree, root string) error {
	path := filepath.Join(tree, imageConfig)
	b, err := os.ReadFile(path)
	if errors.Is(err, fs.ErrNotExist) {
		return nil // starting Python reports it
	}
	if err != nil {
		return err
	}
	homed := rehome(b, root)
	if bytes.Equal(b, homed) {
		return nil
	}
	info, err := os.Stat(path)
	if err != nil {
		return err
	}
	// Images share files by hard link, so replace this one.
	tmp := path + ".myce-home"
	// The digest covers the mode, and this process's umask can differ from the build's.
	if err := errors.Join(os.WriteFile(tmp, homed, 0600), os.Chmod(tmp, info.Mode().Perm())); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}

const sysconfigRebase = `
import sys as _sys
build_time_vars = {k: v.replace(%q, _sys.base_prefix) if isinstance(v, str) else v for k, v in build_time_vars.items()}
`
