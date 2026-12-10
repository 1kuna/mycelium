package env

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"

	"mycelium/v7/confine"
	"mycelium/v7/contract"
)

const (
	publicManifestFile = ".myce-public-files.json"
	// A warm launch checks every path's metadata and reads a rotating batch
	// of contents. A file larger than the budget gets its own turn.
	publicHashBudget = 16 << 20
)

type publicFile struct {
	Path   string
	Mode   fs.FileMode
	Size   int64  `json:",omitempty"`
	Mtime  int64  `json:",omitempty"`
	Target string `json:",omitempty"`
	SHA256 string `json:",omitempty"`
}

func walkPublicFiles(ctx context.Context, dir string, visit func(publicFile) error) error {
	return filepath.WalkDir(dir, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if path == dir {
			if !entry.IsDir() {
				return errors.New("public environment root is not a directory")
			}
			return nil
		}
		rel, err := filepath.Rel(dir, path)
		if err != nil {
			return err
		}
		if rel == markerFile || rel == publicManifestFile {
			if !entry.Type().IsRegular() {
				return errors.New("public environment metadata is not a regular file")
			}
			return nil
		}
		info, err := entry.Info()
		if err != nil {
			return err
		}
		file := publicFile{Path: filepath.ToSlash(rel), Mode: info.Mode()}
		switch {
		case info.Mode().IsRegular():
			file.Size, file.Mtime = info.Size(), info.ModTime().UnixNano()
		case info.IsDir():
		case info.Mode()&fs.ModeSymlink != 0:
			file.Target, err = os.Readlink(path)
			if err != nil {
				return err
			}
		default:
			return fmt.Errorf("unexpected file type at %s", file.Path)
		}
		return visit(file)
	})
}

func publicFileHash(ctx context.Context, dir string, file publicFile) (string, error) {
	f, err := confine.Open(dir, file.Path)
	if err != nil {
		return "", err
	}
	defer f.Close()
	h := sha256.New()
	n, err := io.Copy(h, contextReader{ctx, f})
	if err != nil {
		return "", err
	}
	if n != file.Size {
		return "", fmt.Errorf("size changed while reading %s", file.Path)
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

func writePublicManifest(ctx context.Context, dir string) (string, error) {
	var files []publicFile
	if err := walkPublicFiles(ctx, dir, func(file publicFile) error {
		if file.Mode.IsRegular() {
			var err error
			file.SHA256, err = publicFileHash(ctx, dir, file)
			if err != nil {
				return err
			}
		}
		files = append(files, file)
		return nil
	}); err != nil {
		return "", err
	}
	b, err := json.Marshal(files)
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("%x", sha256.Sum256(b)), writeFile(filepath.Join(dir, publicManifestFile), b)
}

func (c *Cache) verifyPublicManifest(ctx context.Context, key, digest string) error {
	dir := c.envDir(key)
	f, err := confine.Open(dir, publicManifestFile)
	if err != nil {
		return err
	}
	b, err := io.ReadAll(f)
	_ = f.Close()
	if err != nil {
		return err
	}
	if fmt.Sprintf("%x", sha256.Sum256(b)) != digest {
		return errors.New("public environment manifest digest differs")
	}
	var files []publicFile
	if err := json.Unmarshal(b, &files); err != nil {
		return err
	}
	i := 0
	if err := walkPublicFiles(ctx, dir, func(file publicFile) error {
		if i == len(files) {
			return fmt.Errorf("unexpected installed path %s", file.Path)
		}
		want := files[i]
		file.SHA256 = want.SHA256 // checked below for this launch's batch
		if file != want {
			return fmt.Errorf("installed metadata differs at %s", file.Path)
		}
		i++
		return nil
	}); err != nil {
		return err
	}
	if i != len(files) || len(files) == 0 {
		return errors.New("installed paths are missing")
	}

	c.mu.Lock()
	next := c.publicHashNext[key] % len(files)
	c.mu.Unlock()
	var checked int64
	for range files {
		file := files[next]
		if file.Mode.IsRegular() {
			if checked > 0 && file.Size > publicHashBudget-checked {
				break
			}
			got, err := publicFileHash(ctx, dir, file)
			if err != nil {
				return err
			}
			if got != file.SHA256 {
				return fmt.Errorf("installed digest differs at %s", file.Path)
			}
			checked += file.Size
		}
		next = (next + 1) % len(files)
	}
	c.mu.Lock()
	c.publicHashNext[key] = next
	c.mu.Unlock()
	return nil
}

// checkPublicEnvironment runs under the key lock. Quarantine a bad install
// only once existing launch and recovery holds allow its path to move.
func (c *Cache) checkPublicEnvironment(ctx context.Context, key string, logs io.Writer) error {
	dir := c.envDir(key)
	m, err := readMarker(dir)
	if errors.Is(err, fs.ErrNotExist) {
		c.mu.Lock()
		held := c.inUse[key] > 0 || c.recovered > 0
		c.mu.Unlock()
		if held {
			if _, err := os.Lstat(dir); !errors.Is(err, fs.ErrNotExist) {
				return fmt.Errorf("%w: public environment has no completion marker and may be in use", contract.ErrPublicEnvironment)
			}
		}
		return nil // a new or interrupted build follows the normal custody path
	}
	if err == nil {
		if m.Key != key || !m.Public || m.PublicManifestSHA256 == "" {
			err = errors.New("public environment has no current integrity record")
		} else {
			err = c.verifyPublicManifest(ctx, key, m.PublicManifestSHA256)
		}
	}
	if err == nil || ctx.Err() != nil {
		return ctx.Err()
	}
	if removeErr := c.removeEnvironment(key); removeErr != nil {
		return fmt.Errorf("%w: public environment integrity: %w", contract.ErrPublicEnvironment, errors.Join(err, removeErr))
	}
	fmt.Fprintf(logs, "environment %s: discarded invalid public install: %v\n", short(key), err)
	return nil
}
