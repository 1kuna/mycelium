package env

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/csv"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"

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
	if err == nil && overlay == nil {
		err = relocatePython(ctx, dest, source, dest, overwrite)
	}
	if stopped := ctx.Err(); stopped != nil {
		return contract.Activation{}, stopped
	}
	if err != nil {
		return contract.Activation{}, errors.Join(contract.ErrPublicViewUnavailable, err)
	}
	activationRoot := dest
	if overlay != nil {
		activationRoot = overlay.Image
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
		hold, err := reserveLaunchCopy(ctx, c.sweep, source, parent, contract.DiskWrite{Path: dest})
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
	if err := relocatePython(ctx, dest, source, dest, overwrite); err != nil {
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

func reserveLaunchCopy(ctx context.Context, sweep contract.Sweeper, source, destinationVolume string, write contract.DiskWrite) (contract.DiskReservation, error) {
	block, err := localfs.AllocationBlockSize(destinationVolume)
	if err != nil {
		return nil, err
	}
	write.Bytes, err = launchCopyBytes(ctx, source, block)
	if err != nil {
		return nil, err
	}
	return sweep.Reserve(ctx, write)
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

// Make internal links relative once at publication. The links remain valid
// when the image moves into the shared cache or into a worker's attempt.
func normalizeImageLinks(ctx context.Context, image string) error {
	return filepath.WalkDir(image, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if entry.Type()&fs.ModeSymlink == 0 {
			return nil
		}
		target, err := os.Readlink(path)
		if err != nil {
			return err
		}
		absolute := target
		if !filepath.IsAbs(absolute) {
			absolute = filepath.Join(filepath.Dir(path), absolute)
		}
		rel, err := filepath.Rel(image, absolute)
		if err != nil || !filepath.IsLocal(rel) {
			venvBin := filepath.Join(image, "venv", "bin")
			// uv may use an interpreter installed outside the recipe. Only
			// its venv launchers may link outside the image.
			if filepath.Dir(path) == venvBin && filepath.IsAbs(target) && strings.HasPrefix(filepath.Base(path), "python") {
				resolved, err := filepath.EvalSymlinks(path)
				if err != nil {
					return err
				}
				if strings.HasPrefix(resolved, filepath.Dir(image)+string(os.PathSeparator)) {
					return fmt.Errorf("Python launcher points into disposable build storage")
				}
				return nil
			}
			return fmt.Errorf("environment link escapes the image: %s", filepath.Base(path))
		}
		if !filepath.IsAbs(target) {
			return nil
		}
		internal, err := filepath.Rel(filepath.Dir(path), absolute)
		if err != nil {
			return err
		}
		if err := os.Remove(path); err != nil {
			return err
		}
		return os.Symlink(internal, path)
	})
}

// uv writes absolute paths in Python's configuration and generated entry
// points. Rebase them on the destination, including long-shebang wrappers.
func relocatePython(ctx context.Context, image, oldRoot, newRoot string, write func(string, []byte) error) error {
	venv := filepath.Join(image, "venv")
	if _, err := rebaseText(filepath.Join(venv, "pyvenv.cfg"), oldRoot, newRoot, write); err != nil {
		return err
	}
	dir := filepath.Join(venv, "bin")
	entries, err := os.ReadDir(dir)
	if err != nil {
		return err
	}
	changed := make(map[string][]byte)
	for _, entry := range entries {
		if err := ctx.Err(); err != nil {
			return err
		}
		if !entry.Type().IsRegular() {
			continue
		}
		path := filepath.Join(dir, entry.Name())
		isScript, err := hasShebang(path)
		if err != nil {
			return err
		}
		if isScript || strings.HasPrefix(entry.Name(), "activate") {
			b, err := rebaseText(path, oldRoot, newRoot, write)
			if err != nil {
				return err
			}
			if b != nil {
				changed[entry.Name()] = b
			}
		}
	}
	if len(changed) == 0 {
		return nil
	}
	records, err := filepath.Glob(filepath.Join(venv, "lib", "python*", "site-packages", "*.dist-info", "RECORD"))
	if err != nil {
		return err
	}
	for _, record := range records {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := refreshLauncherRecords(record, changed, write); err != nil {
			return err
		}
	}
	return nil
}

func refreshLauncherRecords(path string, scripts map[string][]byte, write func(string, []byte) error) error {
	b, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	if !bytes.Contains(b, []byte("../../../bin/")) {
		return nil
	}
	// uv already verified the source wheel. Update only the entries whose
	// launcher bytes we changed after install for the new environment path.
	rows, err := csv.NewReader(bytes.NewReader(b)).ReadAll()
	if err != nil {
		return err
	}
	dirty := false
	for _, row := range rows {
		if name, ok := strings.CutPrefix(row[0], "../../../bin/"); ok {
			if script, ok := scripts[name]; ok {
				sum := sha256.Sum256(script)
				row[1] = "sha256=" + base64.RawURLEncoding.EncodeToString(sum[:])
				row[2] = strconv.Itoa(len(script))
				dirty = true
			}
		}
	}
	if !dirty {
		return nil
	}
	var out bytes.Buffer
	if err := csv.NewWriter(&out).WriteAll(rows); err != nil {
		return err
	}
	return write(path, out.Bytes())
}

func hasShebang(path string) (bool, error) {
	f, err := os.Open(path)
	if err != nil {
		return false, err
	}
	defer f.Close()
	var prefix [2]byte
	n, err := io.ReadFull(f, prefix[:])
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		return false, nil
	}
	return n == 2 && prefix == [2]byte{'#', '!'}, err
}

func rebaseText(path, oldRoot, newRoot string, write func(string, []byte) error) ([]byte, error) {
	b, err := os.ReadFile(path)
	if err != nil || !bytes.Contains(b, []byte(oldRoot)) {
		return nil, err
	}
	b = bytes.ReplaceAll(b, []byte(oldRoot), []byte(newRoot))
	return b, write(path, b)
}

func overwrite(path string, b []byte) error { return os.WriteFile(path, b, 0) }
