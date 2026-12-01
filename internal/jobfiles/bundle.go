package jobfiles

import (
	"archive/tar"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"io"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"syscall"

	"mycelium/internal/filestore"
)

type Bundle struct {
	Key           string // The existing cache key, independent of source location.
	Files         Manifest
	Source        Ref
	Archive       string
	UnpackedBytes int64
	Recovery      json.RawMessage
}

type BundleCache struct {
	Cache
	Fetch        func(context.Context, string, Ref, string) error
	Admit        func(context.Context, Bundle, string) (release func(), err error)
	BeforeCommit func(context.Context) error
	DiscardTree  func(context.Context, string) error // Worker-local, mount-fenced removal.
}

type bundleRecord struct {
	Files    Manifest        `json:"files"`
	Recovery json.RawMessage `json:"recovery,omitempty"`
}

// AcquireBundle shares the existing build and use locks with a predecessor
// worker. Only owners of this bundle wait for its staging and verification.
func (c BundleCache) AcquireBundle(ctx context.Context, bundle Bundle) (string, func(), error) {
	if err := (Ref{SHA256: bundle.Key}).Validate(); err != nil {
		return "", nil, err
	}
	if err := os.MkdirAll(c.LockDir, 0700); err != nil {
		return "", nil, err
	}
	use, err := c.lock(ctx, bundle.Key+".use", syscall.LOCK_SH, true)
	if err != nil {
		return "", nil, err
	}
	dir, err := c.prepareBundle(ctx, bundle)
	if err != nil {
		return "", nil, errors.Join(err, use.Close())
	}
	return dir, func() { _ = use.Close() }, nil
}

func (c BundleCache) prepareBundle(ctx context.Context, bundle Bundle) (string, error) {
	build, err := c.lock(ctx, bundle.Key+".build", syscall.LOCK_EX, true)
	if err != nil {
		return "", err
	}
	defer build.Close()
	root, err := os.OpenRoot(c.Dir)
	if err != nil {
		return "", err
	}
	defer root.Close()
	if _, err := root.Lstat(bundle.Key); err == nil {
		return c.readyBundle(ctx, root, bundle.Key, bundle)
	} else if !errors.Is(err, os.ErrNotExist) {
		return "", err
	}
	stageJSON, _ := json.Marshal("input-stage:" + bundle.Key)
	stageKey := refForBytes(stageJSON).SHA256
	stageBuild, err := c.lock(ctx, stageKey+".build", syscall.LOCK_EX, true)
	if err != nil {
		return "", err
	}
	defer stageBuild.Close()
	stage := stageKey + ".partial"
	if err := makeDirectories(root, stage); err != nil {
		return "", err
	}
	var release func()
	if err := c.withMetadata(ctx, "admission", func() error {
		var err error
		release, err = c.Admit(ctx, bundle, filepath.Join(c.Dir, stage))
		return err
	}); err != nil {
		return "", err
	}
	defer release()
	if _, err := root.Lstat(filepath.Join(stage, "ready.json")); errors.Is(err, os.ErrNotExist) {
		if err := c.buildBundle(ctx, root, stage, bundle); err != nil {
			return "", err
		}
	} else if err != nil {
		return "", err
	}
	if _, err := c.readyBundle(ctx, root, stage, bundle); err != nil {
		return "", err
	}
	if bundle.Archive != "" {
		if err := remove(root, filepath.Join(stage, "archive")); err != nil {
			return "", err
		}
	}
	if err := c.BeforeCommit(ctx); err != nil {
		return "", err
	}
	if err := c.withMetadata(ctx, "admission", func() error { return root.Rename(stage, bundle.Key) }); err != nil {
		return "", err
	}
	if err := syncDir(root, "."); err != nil {
		return "", err
	}
	return filepath.Join(c.Dir, bundle.Key, "data"), nil
}

func (c BundleCache) buildBundle(ctx context.Context, root *os.Root, stage string, bundle Bundle) error {
	dir := filepath.Join(stage, "data")
	files := bundle.Files
	switch {
	case len(files) > 0:
		if _, err := ValidateManifest(files); err != nil {
			return err
		}
		for _, name := range slices.Sorted(maps.Keys(files)) {
			target := filepath.Join(dir, name)
			if err := makeDirectories(root, filepath.Dir(target)); err != nil {
				return err
			}
			if err := c.fetchBundleFile(ctx, root, name, target, files[name]); err != nil {
				return err
			}
		}
	case bundle.Archive == "":
		if err := c.fetchBundleFile(ctx, root, ".", dir, bundle.Source); err != nil {
			return err
		}
		files = Manifest{".": bundle.Source}
	default:
		archive := filepath.Join(stage, "archive")
		if err := c.fetchBundleFile(ctx, root, ".", archive, bundle.Source); err != nil {
			return err
		}
		if err := verifyAt(ctx, root, archive, bundle.Source); err != nil {
			return err
		}
		// Extraction has no resumable boundary. Its unpublished local tree is
		// rebuildable from the verified archive, which remains in this stage.
		if _, err := root.Lstat(dir); err == nil {
			if err := c.DiscardTree(ctx, filepath.Join(c.Dir, dir)); err != nil {
				return err
			}
		} else if !errors.Is(err, os.ErrNotExist) {
			return err
		}
		var err error
		files, err = extractBundle(ctx, root, archive, dir, bundle.Archive, bundle.UnpackedBytes)
		if err != nil {
			return err
		}
	}
	if err := verifyBundle(ctx, root, dir, files); err != nil {
		return err
	}
	if err := freezeBundle(root, dir); err != nil {
		return err
	}
	data, err := json.Marshal(bundleRecord{Files: files, Recovery: bundle.Recovery})
	if err != nil {
		return err
	}
	return writeRecord(root, filepath.Join(stage, "ready.json"), data)
}

func (c BundleCache) fetchBundleFile(ctx context.Context, root *os.Root, name, target string, ref Ref) error {
	if info, err := root.Lstat(target); err == nil && info.Mode().IsRegular() && info.Size() == ref.SizeBytes {
		return verifyAt(ctx, root, target, ref)
	}
	return c.Fetch(ctx, name, ref, filepath.Join(c.Dir, target))
}

func (c BundleCache) readyBundle(ctx context.Context, root *os.Root, dir string, bundle Bundle) (string, error) {
	record, err := filestore.OpenRegular(root, filepath.Join(dir, "ready.json"))
	if err != nil {
		return "", err
	}
	data, err := io.ReadAll(contextReader{ctx, record})
	if err := errors.Join(err, record.Close()); err != nil {
		return "", err
	}
	var ready bundleRecord
	if err := json.Unmarshal(data, &ready); err != nil || ready.Files == nil ||
		len(bundle.Files) > 0 && !maps.Equal(bundle.Files, ready.Files) ||
		len(bundle.Files) == 0 && bundle.Archive == "" && !maps.Equal(ready.Files, Manifest{".": bundle.Source}) {
		return "", filestore.ErrIntegrity
	}
	payload := filepath.Join(dir, "data")
	signature, err := bundleSignature(filepath.Join(c.Dir, payload))
	if err != nil {
		return "", err
	}
	name := filepath.Join(dir, "verified.json")
	witness, err := openMirrorRecord(root, name, 256)
	if err != nil || string(witness) != signature {
		if err := verifyBundle(ctx, root, payload, ready.Files); err != nil {
			return "", err
		}
		if err := writeRecord(root, name, []byte(signature)); err != nil {
			return "", err
		}
	}
	now := c.Now()
	if err := root.Chtimes(filepath.Join(dir, "ready.json"), now, now); err != nil {
		return "", err
	}
	return filepath.Join(c.Dir, payload), nil
}

func verifyAt(ctx context.Context, root *os.Root, name string, ref Ref) error {
	f, err := filestore.OpenRegular(root, name)
	if err != nil {
		return err
	}
	actual, err := filestore.Copy(ctx, io.Discard, f, ref.SizeBytes)
	if err := errors.Join(err, f.Close()); err != nil {
		return err
	}
	if actual != ref {
		return filestore.ErrIntegrity
	}
	return nil
}

func verifyBundle(ctx context.Context, root *os.Root, dir string, files Manifest) error {
	if ref, single := files["."]; single && len(files) == 1 {
		return verifyAt(ctx, root, dir, ref)
	}
	if _, err := ValidateManifest(files); err != nil {
		return err
	}
	seen := 0
	err := fs.WalkDir(root.FS(), dir, func(name string, entry fs.DirEntry, err error) error {
		if err != nil || entry.IsDir() {
			return err
		}
		rel, err := filepath.Rel(dir, name)
		if err != nil {
			return err
		}
		ref, ok := files[rel]
		if !ok {
			return filestore.ErrIntegrity
		}
		seen++
		return verifyAt(ctx, root, name, ref)
	})
	if seen != len(files) && err == nil {
		return filestore.ErrIntegrity
	}
	return err
}

func freezeBundle(root *os.Root, dir string) error {
	dirs := []string{}
	err := fs.WalkDir(root.FS(), dir, func(name string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if entry.IsDir() {
			dirs = append(dirs, name)
			return nil
		}
		if !entry.Type().IsRegular() {
			return filestore.ErrIntegrity
		}
		info, err := entry.Info()
		if err != nil {
			return err
		}
		return root.Chmod(name, 0400|info.Mode().Perm()&0111)
	})
	if err != nil {
		return err
	}
	for _, name := range slices.Backward(dirs) {
		if err := errors.Join(root.Chmod(name, 0500), syncDir(root, name)); err != nil {
			return err
		}
	}
	return nil
}

func bundleSignature(dir string) (string, error) {
	// Preserve the predecessor's verification witness format.
	type entry struct {
		Name   string
		Size   int64
		Mode   os.FileMode
		MTime  int64
		Inode  uint64
		Change any
	}
	var entries []entry
	err := filepath.WalkDir(dir, func(name string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		info, err := d.Info()
		if err != nil {
			return err
		}
		stat, ok := info.Sys().(*syscall.Stat_t)
		if !ok || d.Type()&os.ModeSymlink != 0 {
			return filestore.ErrIntegrity
		}
		fields := reflect.ValueOf(stat).Elem()
		change := fields.FieldByName("Ctim")
		if !change.IsValid() {
			change = fields.FieldByName("Ctimespec")
		}
		if !change.IsValid() {
			return errors.New("bundle change time unavailable")
		}
		rel, err := filepath.Rel(dir, name)
		if err != nil {
			return err
		}
		entries = append(entries, entry{rel, info.Size(), info.Mode(), info.ModTime().UnixNano(), stat.Ino, change.Interface()})
		return nil
	})
	if err != nil {
		return "", err
	}
	data, err := json.Marshal(entries)
	return refForBytes(data).SHA256, err
}

func extractBundle(ctx context.Context, root *os.Root, source, dir, format string, limit int64) (Manifest, error) {
	f, err := filestore.OpenRegular(root, source)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	var stream io.Reader = contextReader{ctx, f}
	switch format {
	case "tar.gz":
		zip, err := gzip.NewReader(stream)
		if err != nil {
			return nil, err
		}
		defer zip.Close()
		stream = zip
	case "tar":
	default:
		return nil, errors.New("unsupported bundle archive format")
	}
	if err := root.Mkdir(dir, 0700); err != nil {
		return nil, err
	}
	reader := tar.NewReader(contextReader{ctx, stream})
	files := Manifest{}
	for {
		h, err := reader.Next()
		if err == io.EOF {
			_, err := ValidateManifest(files)
			return files, err
		}
		if err != nil {
			return nil, err
		}
		name := strings.TrimSuffix(strings.TrimPrefix(h.Name, "./"), "/")
		if name == "" && h.Typeflag == tar.TypeDir {
			continue
		}
		if !relativeName(name) {
			return nil, errors.New("invalid bundle member path")
		}
		dest := filepath.Join(dir, name)
		if h.Typeflag == tar.TypeDir {
			if err := makeDirectories(root, dest); err != nil {
				return nil, err
			}
			continue
		}
		if h.Typeflag != tar.TypeReg && h.Typeflag != tar.TypeRegA || h.Size < 0 || h.Size > limit {
			return nil, errors.New("invalid bundle member type or size")
		}
		limit -= h.Size
		if err := makeDirectories(root, filepath.Dir(dest)); err != nil {
			return nil, err
		}
		out, err := root.OpenFile(dest, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600|os.FileMode(h.Mode)&0111)
		if err != nil {
			return nil, err
		}
		ref, err := filestore.Copy(ctx, out, reader, h.Size)
		if err := errors.Join(err, out.Sync(), out.Close()); err != nil {
			return nil, err
		}
		files[name] = ref
	}
}
