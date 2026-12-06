package myce

import (
	"archive/tar"
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"

	"mycelium/internal/bytestore"
)

// stageAttemptFiles builds the work tree independently of the blob transport.
func stageAttemptFiles(ctx context.Context, dir string, source bool, files FileManifest, copyFile func(context.Context, string, FileRef, string) error) error {
	const archive = ".myce-source.tar"
	if source {
		ref, ok := files[archive]
		if !ok {
			return errors.New("missing frozen source archive")
		}
		dest := filepath.Join(dir, archive)
		if err := copyFile(ctx, archive, ref, dest); err != nil {
			return withStagingCause(archive, ref, "copy", err)
		}
		if err := extractJobSourceContext(ctx, dest, dir); err != nil {
			return withStagingCause(archive, ref, "source_extract", err)
		}
	}
	for name, ref := range files {
		if err := sharedInputProgress(ctx); err != nil {
			return withStagingCause(name, ref, "source_replace", err)
		}
		if source {
			if name == archive {
				continue
			}
			// Explicit inputs replace source files only after archive extraction.
			if err := removeSourceInput(dir, name); err != nil {
				return withStagingCause(name, ref, "source_replace", err)
			}
		}
		if err := copyFile(ctx, name, ref, filepath.Join(dir, name)); err != nil {
			return withStagingCause(name, ref, "source_replace", err)
		}
	}
	return nil
}

// Walk each ancestry before replacing a source file. An explicit input must
// never follow an archived link, including a link to another source directory.
func removeSourceInput(root, name string) error {
	if !safeRelative(name) {
		return errors.New("invalid source input name")
	}
	for p := filepath.Dir(name); p != "."; p = filepath.Dir(p) {
		info, err := os.Lstat(filepath.Join(root, p))
		if os.IsNotExist(err) {
			continue
		}
		if err != nil {
			return err
		}
		if !info.IsDir() {
			return errors.New("input ancestry is not a directory")
		}
	}
	p := filepath.Join(root, name)
	info, err := os.Lstat(p)
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		return err
	}
	if info.IsDir() {
		return errors.New("input overlaps a source directory")
	}
	return os.Remove(p)
}

func extractJobSourceContext(ctx context.Context, archive, root string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	f, err := os.Open(archive)
	if err != nil {
		return err
	}
	defer f.Close()
	tr := tar.NewReader(contextReader{ctx, f})
	links := map[string]string{}
	seen := map[string]bool{}
	for {
		if err := sharedInputProgress(ctx); err != nil {
			return err
		}
		h, err := tr.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			return err
		}
		name := h.Name
		if !safeRelative(name) || name == ".myce-source.tar" || name == ".myce-inputs" || strings.HasPrefix(name, ".myce-inputs/") || seen[name] {
			return errors.New("invalid source archive name")
		}
		seen[name] = true
		for p := filepath.Dir(name); p != "."; p = filepath.Dir(p) {
			if _, ok := links[p]; ok {
				return errors.New("source traverses a symlink")
			}
		}
		dest := filepath.Join(root, name)
		switch h.Typeflag {
		case tar.TypeReg:
			if err = os.MkdirAll(filepath.Dir(dest), 0700); err != nil {
				return err
			}
			out, err := os.OpenFile(dest, os.O_CREATE|os.O_EXCL|os.O_WRONLY, os.FileMode(h.Mode)&0777)
			if err != nil {
				return err
			}
			_, copyErr := io.CopyN(out, tr, h.Size)
			if err = errors.Join(copyErr, out.Close()); err != nil {
				return err
			}
		case tar.TypeSymlink:
			target := h.Linkname
			resolved := filepath.Clean(filepath.Join(filepath.Dir(name), target))
			if target == "" || filepath.IsAbs(target) || strings.ContainsAny(target, "\\\x00\r\n") || !(resolved == "." || safeRelative(resolved)) {
				return errors.New("source symlink escapes archive")
			}
			links[name] = target
		default:
			return errors.New("source archive contains unsupported file type")
		}
	}
	if err = bytestore.ValidateSourceNames(seen, links); err != nil {
		return err
	}
	// Publish links after regular files, so no archive member can traverse one.
	for name, target := range links {
		if err := sharedInputProgress(ctx); err != nil {
			return err
		}
		dest := filepath.Join(root, name)
		if err = os.MkdirAll(filepath.Dir(dest), 0700); err != nil {
			return err
		}
		if err = os.Symlink(target, dest); err != nil {
			return err
		}
	}
	return nil
}
