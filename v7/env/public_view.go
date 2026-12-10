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

	"mycelium/v7/contract"
)

// probeClone tests a real file between the image and attempt volumes before
// starting a cold build. Directory-only clones do not exercise Linux reflinks.
func (c *Cache) probeClone(ctx context.Context, dest string) (err error) {
	probes := filepath.Join(c.root, publicBuilds)
	if err := os.MkdirAll(probes, 0700); err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(dest), 0700); err != nil {
		return err
	}
	src, err := os.CreateTemp(probes, ".clone-probe-")
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, os.Remove(src.Name())) }()
	_, err = src.Write([]byte{0})
	if err := errors.Join(err, src.Close()); err != nil {
		return err
	}
	probe, err := os.MkdirTemp(filepath.Dir(dest), ".clone-probe-")
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, os.RemoveAll(probe)) }()
	if c.cloneTree(ctx, src.Name(), filepath.Join(probe, "sample")) == "" {
		if err := ctx.Err(); err != nil {
			return err
		}
		return contract.ErrPublicViewUnavailable
	}
	return ctx.Err()
}

func (c *Cache) privateView(ctx context.Context, source string, req contract.EnvRequest, m marker) (_ contract.Activation, err error) {
	start := c.clock.Now()
	dest := req.ViewRoot
	if err := os.MkdirAll(filepath.Dir(dest), 0700); err != nil {
		return contract.Activation{}, err
	}
	if _, err := os.Lstat(dest); !errors.Is(err, fs.ErrNotExist) {
		return contract.Activation{}, fmt.Errorf("attempt environment path already exists or is inaccessible")
	}
	defer func() {
		if err != nil {
			if cleanupErr := os.RemoveAll(dest); cleanupErr != nil {
				err = fmt.Errorf("remove incomplete environment view: %w", cleanupErr)
			}
		}
	}()
	method := c.cloneTree(ctx, source, dest)
	if err := ctx.Err(); err != nil {
		return contract.Activation{}, err
	}
	if method == "" {
		return contract.Activation{}, contract.ErrPublicViewUnavailable
	}
	if err := relocatePython(ctx, dest, source, dest, overwrite); err != nil {
		return contract.Activation{}, err
	}
	if err := ctx.Err(); err != nil {
		return contract.Activation{}, err
	}
	act := activation(dest, m)
	act.View = &contract.EnvironmentView{Method: method, Duration: c.clock.Now().Sub(start)}
	return act, nil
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
