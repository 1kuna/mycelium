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
	defer func() {
		if err != nil {
			err = errors.Join(err, removeView(dest))
		}
	}()
	var block uint64
	if c.sweep != nil {
		block, err = localfs.AllocationUnit(parent)
		if err != nil {
			return contract.Activation{}, err
		}
	}
	reserve := func(bytes uint64) (func(), error) {
		if c.sweep == nil {
			return func() {}, nil
		}
		r, err := c.sweep.Reserve(ctx, parent, bytes)
		if err != nil {
			return nil, err
		}
		return r.Release, nil
	}
	actFor := func(path, method string) contract.Activation {
		act := activation(path, m)
		act.View = &contract.EnvironmentView{Method: method, Duration: c.clock.Now().Sub(start)}
		return act
	}
	if runner, ok := c.run.(interface {
		PrepareOverlay(context.Context, contract.EnvironmentOverlay, string) bool
	}); ok {
		// Root, upper, and work plus overlayfs's internal work directory.
		release, err := reserve(4 * block)
		if err != nil {
			return contract.Activation{}, err
		}
		view := contract.EnvironmentOverlay{Image: source, Root: dest}
		prepared := runner.PrepareOverlay(ctx, view, req.Isolation)
		if !prepared || ctx.Err() != nil {
			err = removeView(dest)
		}
		release()
		if err != nil {
			return contract.Activation{}, err
		}
		if prepared {
			c.setCopyBytes(m.Key, 0)
			act := actFor(source, "overlayfs")
			act.Overlay = &view
			return act, ctx.Err()
		}
	}
	if err := ctx.Err(); err != nil {
		return contract.Activation{}, err
	}
	var metadata, bytes uint64
	if block != 0 && m.Entries != 0 {
		metadata = min(m.Entries, math.MaxUint64/block) * block
	} else if block != 0 {
		// Images published before entry counts remain usable.
		metadata, bytes, err = viewBudgets(ctx, source, block)
		if err != nil {
			return contract.Activation{}, err
		}
	}
	release, err := reserve(metadata)
	if err != nil {
		return contract.Activation{}, err
	}
	method := clonePublicTree(ctx, source, dest)
	if method == "" || ctx.Err() != nil {
		err = removeView(dest)
	}
	release()
	if err = errors.Join(err, ctx.Err()); err != nil {
		return contract.Activation{}, err
	}
	if method == "" {
		if block != 0 && bytes == 0 {
			_, bytes, err = viewBudgets(ctx, source, block)
			if err != nil {
				return contract.Activation{}, err
			}
		}
		c.setCopyBytes(m.Key, bytes)
		release, err := reserve(bytes + min(req.MinScratch, math.MaxUint64-bytes))
		if err != nil {
			return contract.Activation{}, err
		}
		err = copyPublicTree(ctx, source, dest)
		if err != nil {
			err = errors.Join(err, removeView(dest))
		}
		release()
		if err != nil {
			return contract.Activation{}, err
		}
		method = "copy"
	} else {
		c.setCopyBytes(m.Key, 0)
	}
	rewrite := func(path string, data []byte) error {
		// Rewriting a clone can allocate all of the changed file's blocks.
		release, err := reserve(localfs.WriteBudget(uint64(len(data)), block))
		if err != nil {
			return err
		}
		defer release()
		return overwrite(path, data)
	}
	if err := relocatePython(ctx, dest, source, dest, rewrite); err != nil {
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
func viewBudgets(ctx context.Context, source string, block uint64) (metadata, total uint64, _ error) {
	err := filepath.WalkDir(source, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		var payload uint64
		if entry.Type().IsRegular() {
			info, err := entry.Info()
			if err != nil {
				return err
			}
			payload = uint64(info.Size())
		}
		metadata += min(block, math.MaxUint64-metadata)
		total += min(localfs.WriteBudget(payload, block), math.MaxUint64-total)
		return nil
	})
	return metadata, total, err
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

func copyPublicTree(ctx context.Context, source, dest string) error {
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
			return os.Mkdir(target, info.Mode().Perm())
		case info.Mode().IsRegular():
			return copyPublicFile(ctx, path, target, info.Mode().Perm())
		case info.Mode()&fs.ModeSymlink != 0:
			link, err := os.Readlink(path)
			if err != nil {
				return err
			}
			return os.Symlink(link, target)
		default:
			return fmt.Errorf("unexpected environment file type at %s", rel)
		}
	})
}

func copyPublicFile(ctx context.Context, src, dst string, mode fs.FileMode) error {
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer in.Close()
	out, err := os.OpenFile(dst, os.O_WRONLY|os.O_CREATE|os.O_EXCL, mode)
	if err != nil {
		return err
	}
	_, err = io.Copy(out, contextReader{ctx, in})
	return errors.Join(err, out.Close())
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
