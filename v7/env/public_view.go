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
	"strconv"
	"strings"
	"time"

	"mycelium/v7/contract"
)

func (c *Cache) privateView(ctx context.Context, source, dest string, bytes uint64) (_ contract.EnvironmentView, err error) {
	start := time.Now()
	if err := os.MkdirAll(filepath.Dir(dest), 0700); err != nil {
		return contract.EnvironmentView{}, err
	}
	if _, err := os.Lstat(dest); !errors.Is(err, fs.ErrNotExist) {
		return contract.EnvironmentView{}, fmt.Errorf("attempt environment path already exists or is inaccessible")
	}
	defer func() {
		if err != nil {
			err = errors.Join(err, os.RemoveAll(dest))
		}
	}()
	method := clonePublicTree(ctx, source, dest)
	if err := ctx.Err(); err != nil {
		return contract.EnvironmentView{}, err
	}
	if method == "" {
		if err := os.RemoveAll(dest); err != nil {
			return contract.EnvironmentView{}, err
		}
		if c.sweep != nil {
			if err := c.sweep.Need(ctx, filepath.Dir(dest), bytes); err != nil {
				return contract.EnvironmentView{}, err
			}
		}
		if err := copyPublicTree(ctx, source, dest); err != nil {
			return contract.EnvironmentView{}, err
		}
		method = "copy"
	}
	if err := relocatePython(ctx, dest, source, dest); err != nil {
		return contract.EnvironmentView{}, err
	}
	return contract.EnvironmentView{Method: method, Duration: time.Since(start)}, ctx.Err()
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
