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
	"math"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"mycelium/v7/contract"
	"mycelium/v7/localfs"
)

func (c *Cache) privateView(ctx context.Context, source string, req contract.EnvRequest, m marker) (_ contract.Activation, err error) {
	start := c.clock.Now()
	dest := req.ViewRoot
	parent := filepath.Dir(dest)
	if err := os.MkdirAll(parent, 0700); err != nil {
		return contract.Activation{}, err
	}
	if _, err := os.Lstat(dest); !errors.Is(err, fs.ErrNotExist) {
		return contract.Activation{}, fmt.Errorf("attempt environment path already exists or is inaccessible")
	}
	var reservation contract.DiskReservation
	defer func() {
		if err != nil {
			err = errors.Join(err, removeView(dest))
		}
		if reservation != nil {
			reservation.Release()
		}
	}()
	actFor := func(path, method string) contract.Activation {
		act := activation(path, m)
		act.View = &contract.EnvironmentView{Method: method, Duration: c.clock.Now().Sub(start)}
		return act
	}
	if runner, ok := c.run.(interface {
		PrepareOverlay(context.Context, contract.EnvironmentOverlay, string) bool
	}); ok {
		view := contract.EnvironmentOverlay{Image: source, Root: dest}
		if runner.PrepareOverlay(ctx, view, req.Isolation) {
			c.setCopyBytes(m.Key, 0)
			act := actFor(source, "overlayfs")
			act.Overlay = &view
			return act, ctx.Err()
		}
		if err := removeView(dest); err != nil {
			return contract.Activation{}, err
		}
	}
	if err := ctx.Err(); err != nil {
		return contract.Activation{}, err
	}
	method := clonePublicTree(ctx, source, dest)
	if err := ctx.Err(); err != nil {
		return contract.Activation{}, err
	}
	if method == "" {
		if err := os.RemoveAll(dest); err != nil {
			return contract.Activation{}, err
		}
		block, err := localfs.AllocationUnit(parent)
		if err != nil {
			return contract.Activation{}, err
		}
		if c.sweep != nil {
			bytes, err := copyBudget(ctx, source, block)
			if err != nil {
				return contract.Activation{}, err
			}
			c.setCopyBytes(m.Key, bytes)
			reservation, err = c.sweep.Reserve(ctx, parent, bytes+min(req.MinScratch, math.MaxUint64-bytes))
			if err != nil {
				return contract.Activation{}, err
			}
		}
		if err := copyPublicTree(ctx, source, dest, block, reservation); err != nil {
			return contract.Activation{}, err
		}
		method = "copy"
	} else {
		c.setCopyBytes(m.Key, 0)
	}
	if err := relocatePython(ctx, dest, source, dest); err != nil {
		return contract.Activation{}, err
	}
	return actFor(dest, method), ctx.Err()
}

// The overlay driver may leave its internal work directory mode 000.
func removeView(dest string) error {
	if err := os.Chmod(filepath.Join(dest, "work", "work"), 0700); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	return os.RemoveAll(dest)
}

// A fallback writes full files, including formerly sparse and shared input
// blocks. Round each file up and allow a block per entry for metadata.
func copyBudget(ctx context.Context, source string, block uint64) (uint64, error) {
	var total uint64
	err := filepath.WalkDir(source, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		cost := block
		if entry.Type().IsRegular() {
			info, err := entry.Info()
			if err != nil {
				return err
			}
			cost += copyBlocks(uint64(info.Size()), block)
		}
		total += min(cost, math.MaxUint64-total)
		return nil
	})
	return total, err
}

func (c *Cache) setCopyBytes(key string, bytes uint64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if bytes == 0 {
		delete(c.copySizes, key)
	} else {
		c.copySizes[key] = bytes
	}
}

func copyBlocks(bytes, block uint64) uint64 {
	return (bytes + block - 1) / block * block
}

func copyPublicTree(ctx context.Context, source, dest string, block uint64, r contract.DiskReservation) error {
	disk := copyAllocation{block: block, reservation: r}
	return filepath.WalkDir(source, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		rel, err := filepath.Rel(source, path)
		if err != nil {
			return err
		}
		target := filepath.Join(dest, rel)
		info, err := entry.Info()
		if err != nil {
			return err
		}
		switch {
		case entry.IsDir():
			return disk.create(func() error { return os.Mkdir(target, info.Mode().Perm()) })
		case info.Mode().IsRegular():
			return disk.copyFile(ctx, path, target, info.Mode().Perm())
		case info.Mode()&fs.ModeSymlink != 0:
			link, err := os.Readlink(path)
			if err != nil {
				return err
			}
			return disk.create(func() error { return os.Symlink(link, target) })
		default:
			return fmt.Errorf("unexpected environment file type at %s", rel)
		}
	})
}

type copyAllocation struct {
	block       uint64
	reservation contract.DiskReservation
}

func (d copyAllocation) spend(write func() uint64) {
	if d.reservation != nil {
		d.reservation.Spend(write)
	} else {
		write()
	}
}

func (d copyAllocation) create(op func() error) (err error) {
	d.spend(func() uint64 {
		err = op()
		if err != nil {
			return 0
		}
		return d.block
	})
	return err
}

func (d copyAllocation) copyFile(ctx context.Context, src, dst string, mode fs.FileMode) error {
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer in.Close()
	var out *os.File
	if err := d.create(func() error {
		var createErr error
		out, createErr = os.OpenFile(dst, os.O_WRONLY|os.O_CREATE|os.O_EXCL, mode)
		return createErr
	}); err != nil {
		return err
	}
	// io.Copy reads outside the accounting lock and writes one buffer at a time.
	writer := &reservedCopyWriter{out: out, disk: d}
	_, err = io.Copy(writer, contextReader{ctx, in})
	return errors.Join(err, out.Close())
}

type reservedCopyWriter struct {
	out     *os.File
	disk    copyAllocation
	written uint64
}

func (w *reservedCopyWriter) Write(p []byte) (n int, err error) {
	w.disk.spend(func() uint64 {
		before := copyBlocks(w.written, w.disk.block)
		n, err = w.out.Write(p)
		w.written += uint64(n)
		return copyBlocks(w.written, w.disk.block) - before
	})
	return n, err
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
func relocatePython(ctx context.Context, image, oldRoot, newRoot string) error {
	venv := filepath.Join(image, "venv")
	if _, err := rebaseText(filepath.Join(venv, "pyvenv.cfg"), oldRoot, newRoot); err != nil {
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
			b, err := rebaseText(path, oldRoot, newRoot)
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
		if err := refreshLauncherRecords(record, changed); err != nil {
			return err
		}
	}
	return nil
}

func refreshLauncherRecords(path string, scripts map[string][]byte) error {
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
	return os.WriteFile(path, out.Bytes(), 0)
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

func rebaseText(path, oldRoot, newRoot string) ([]byte, error) {
	b, err := os.ReadFile(path)
	if err != nil || !bytes.Contains(b, []byte(oldRoot)) {
		return nil, err
	}
	b = bytes.ReplaceAll(b, []byte(oldRoot), []byte(newRoot))
	return b, os.WriteFile(path, b, 0)
}
