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
)

type Bundle struct {
	Key           string // The existing cache key, independent of source location.
	Files         Manifest
	Source        Ref
	Archive       string
	UnpackedBytes int64
	Recovery      json.RawMessage
	LoadManifest  func(context.Context) (Manifest, error) // Source manifest, loaded on a cold build only.
}

type BundleCache struct {
	Cache
	Fetch        func(context.Context, string, Ref, string) error
	Admit        func(context.Context, Bundle, string) (release func(), err error)
	BeforeBuild  func(context.Context) error
	Progress     func(context.Context) error
	BeforeCommit func(context.Context) error
	DiscardTree  func(context.Context, string) error // Worker-local, mount-fenced removal.
	OnReady      func(warm bool, files Manifest)
	CheckChanged func() error // Called before replacing a verification witness.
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
		dir, files, err := c.readyBundle(ctx, root, bundle.Key, bundle)
		if err == nil && len(bundle.Recovery) != 0 {
			err = writeRecord(root, filepath.Join(bundle.Key, "recovery.json"), bundle.Recovery)
		}
		if err == nil && c.OnReady != nil {
			c.OnReady(true, files)
		}
		return dir, err
	} else if !errors.Is(err, os.ErrNotExist) {
		return "", err
	}
	// Older workers used a disposable directory named after the bundle.
	// Its build lock is the one already held above.
	if _, err := root.Lstat(bundle.Key + ".partial"); err == nil && c.DiscardTree != nil {
		if err := c.DiscardTree(ctx, filepath.Join(c.Dir, bundle.Key+".partial")); err != nil {
			return "", err
		}
	} else if err != nil && !errors.Is(err, os.ErrNotExist) {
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
	// A crashed predecessor's reservation no longer owns these bytes. Retire
	// it before any extraction resets the prefix another admission can measure.
	if err := c.withMetadata(ctx, "admission", func() error {
		return remove(root, stageKey+".reservation")
	}); err != nil {
		return "", err
	}
	if err := makeDirectories(root, stage); err != nil {
		return "", err
	}
	if err := writeRecord(root, filepath.Join(stage, "resume"), []byte(bundle.Key)); err != nil {
		return "", err
	}
	if len(bundle.Recovery) != 0 {
		if err := writeRecord(root, filepath.Join(stage, "recovery.json"), bundle.Recovery); err != nil {
			return "", err
		}
	}
	_, err = c.prepareStage(ctx, root, stage, bundle, func(files Manifest) error {
		if c.BeforeCommit != nil {
			if err := c.BeforeCommit(ctx); err != nil {
				return err
			}
		}
		if err := c.withMetadata(ctx, "admission", func() error {
			if err := ctx.Err(); err != nil {
				return err
			}
			return root.Rename(stage, bundle.Key)
		}); err != nil {
			return err
		}
		if err := syncDir(root, "."); err != nil {
			return err
		}
		if c.OnReady != nil {
			c.OnReady(false, files)
		}
		return nil
	})
	if err != nil {
		return "", err
	}
	return filepath.Join(c.Dir, bundle.Key, "data"), nil
}

// PreparePrivate uses the same durable bundle record at the attempt's existing
// private path. The attempt owns the directory and its execution fence.
func (c BundleCache) PreparePrivate(ctx context.Context, bundle Bundle, name string) (string, error) {
	if !relativeName(name) || filepath.Base(name) != name {
		return "", errors.New("invalid private input name")
	}
	if err := os.MkdirAll(c.Dir, 0700); err != nil {
		return "", err
	}
	root, err := os.OpenRoot(c.Dir)
	if err != nil {
		return "", err
	}
	defer root.Close()
	if err := makeDirectories(root, name); err != nil {
		return "", err
	}
	return c.prepareStage(ctx, root, name, bundle, nil)
}

func (c BundleCache) prepareStage(ctx context.Context, root *os.Root, stage string, bundle Bundle, publish func(Manifest) error) (string, error) {
	ready := filepath.Join(stage, "ready.json")
	_, err := readBundleRecord(ctx, root, ready)
	var malformed *json.SyntaxError
	if errors.As(err, &malformed) {
		if err := remove(root, ready); err != nil {
			return "", err
		}
		err = os.ErrNotExist
	}
	if errors.Is(err, os.ErrNotExist) {
		if bundle.LoadManifest != nil {
			bundle.Files, err = bundle.LoadManifest(ctx)
			if err != nil {
				return "", err
			}
		}
		if bundle.Archive != "" {
			// A discarded extraction must never count toward the reservation.
			dir := filepath.Join(stage, "data")
			if _, err := root.Lstat(dir); err == nil {
				if err := c.DiscardTree(ctx, filepath.Join(c.Dir, dir)); err != nil {
					return "", err
				}
			} else if !errors.Is(err, os.ErrNotExist) {
				return "", err
			}
		}
		if c.Admit != nil {
			release, err := c.Admit(ctx, bundle, filepath.Join(c.Dir, stage))
			if err != nil {
				return "", err
			}
			defer release()
		}
		if c.BeforeBuild != nil {
			if err := c.BeforeBuild(ctx); err != nil {
				return "", err
			}
		}
		if err := c.buildBundle(ctx, root, stage, bundle); err != nil {
			if errors.Is(err, ErrIntegrity) && c.DiscardTree != nil {
				err = errors.Join(err, c.DiscardTree(context.WithoutCancel(ctx), filepath.Join(c.Dir, stage)))
			}
			return "", err
		}
	} else if err != nil {
		return "", err
	}
	path, files, err := c.readyBundle(ctx, root, stage, bundle)
	if err != nil {
		return "", err
	}
	if bundle.Archive != "" {
		if err := remove(root, filepath.Join(stage, "archive")); err != nil {
			return "", err
		}
	}
	if publish != nil {
		if err := publish(files); err != nil {
			return "", err
		}
	}
	return path, nil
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
		var err error
		files, err = extractBundle(ctx, root, archive, dir, bundle.Archive, bundle.UnpackedBytes)
		if err != nil {
			return err
		}
	}
	if err := c.freezeBundle(ctx, root, dir); err != nil {
		return err
	}
	signature, err := TreeSignature(filepath.Join(c.Dir, dir), true)
	if err != nil {
		return err
	}
	if err := verifyBundle(ctx, root, dir, files); err != nil {
		return err
	}
	if err := writeRecord(root, filepath.Join(stage, "verified.json"), []byte(signature)); err != nil {
		return err
	}
	data, err := json.Marshal(bundleRecord{Files: files, Recovery: bundle.Recovery})
	if err != nil {
		return err
	}
	return replaceRecordMode(root, filepath.Join(stage, "ready.json"), data, true, 0400)
}

func (c BundleCache) fetchBundleFile(ctx context.Context, root *os.Root, name, target string, ref Ref) error {
	if info, err := root.Lstat(target); err == nil && info.Mode().IsRegular() && info.Size() == ref.SizeBytes {
		return verifyAt(ctx, root, target, ref)
	}
	return c.Fetch(ctx, name, ref, filepath.Join(c.Dir, target))
}

func readBundleRecord(ctx context.Context, root *os.Root, name string) (bundleRecord, error) {
	var ready bundleRecord
	record, err := OpenRegular(root, name)
	if err != nil {
		return ready, err
	}
	data, err := io.ReadAll(contextReader{ctx, record})
	if err := errors.Join(err, record.Close()); err != nil {
		return ready, err
	}
	err = json.Unmarshal(data, &ready)
	return ready, err
}

func (c BundleCache) readyBundle(ctx context.Context, root *os.Root, dir string, bundle Bundle) (string, Manifest, error) {
	ready, err := readBundleRecord(ctx, root, filepath.Join(dir, "ready.json"))
	if err != nil {
		return "", nil, err
	}
	if ready.Files == nil ||
		len(bundle.Files) > 0 && !maps.Equal(bundle.Files, ready.Files) ||
		len(bundle.Files) == 0 && bundle.Archive == "" && bundle.LoadManifest == nil && !maps.Equal(ready.Files, Manifest{".": bundle.Source}) {
		return "", nil, ErrIntegrity
	}
	payload := filepath.Join(dir, "data")
	signature, err := TreeSignature(filepath.Join(c.Dir, payload), true)
	if err != nil {
		return "", nil, err
	}
	name := filepath.Join(dir, "verified.json")
	witness, err := openMirrorRecord(root, name, 256)
	if err != nil || string(witness) != signature {
		if dir == bundle.Key && c.CheckChanged != nil {
			if err := c.CheckChanged(); err != nil {
				return "", nil, err
			}
		}
		if err := verifyBundle(ctx, root, payload, ready.Files); err != nil {
			return "", nil, err
		}
		if err := writeRecord(root, name, []byte(signature)); err != nil {
			return "", nil, err
		}
	}
	now := c.Now()
	if err := root.Chtimes(filepath.Join(dir, "ready.json"), now, now); err != nil {
		return "", nil, err
	}
	return filepath.Join(c.Dir, payload), ready.Files, nil
}

func verifyAt(ctx context.Context, root *os.Root, name string, ref Ref) error {
	f, err := OpenRegular(root, name)
	if err != nil {
		return err
	}
	actual, err := Copy(ctx, io.Discard, f, ref.SizeBytes)
	if err := errors.Join(err, f.Close()); err != nil {
		return err
	}
	if actual != ref {
		return ErrIntegrity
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
			return ErrIntegrity
		}
		seen++
		return verifyAt(ctx, root, name, ref)
	})
	if seen != len(files) && err == nil {
		return ErrIntegrity
	}
	return err
}

func (c BundleCache) freezeBundle(ctx context.Context, root *os.Root, dir string) error {
	dirs := []string{}
	err := fs.WalkDir(root.FS(), dir, func(name string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if err := c.bundleProgress(ctx); err != nil {
			return err
		}
		if entry.IsDir() {
			dirs = append(dirs, name)
			return nil
		}
		if !entry.Type().IsRegular() {
			return ErrIntegrity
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
		if err := c.bundleProgress(ctx); err != nil {
			return err
		}
		if err := errors.Join(root.Chmod(name, 0500), syncDir(root, name)); err != nil {
			return err
		}
	}
	return nil
}

func (c BundleCache) bundleProgress(ctx context.Context) error {
	if c.Progress != nil {
		return c.Progress(ctx)
	}
	return ctx.Err()
}

// TreeSignature records inode and change time as well as size and mtime.
// It preserves the predecessor's on-disk witness format for immutable bundles.
func TreeSignature(dir string, immutable bool) (string, error) {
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
		if !ok || info.Mode()&os.ModeSymlink != 0 || immutable &&
			(!info.IsDir() && !info.Mode().IsRegular() || info.Mode().Perm()&0222 != 0) {
			return ErrIntegrity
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
	f, err := OpenRegular(root, source)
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
		ref, err := Copy(ctx, out, reader, h.Size)
		if err := errors.Join(err, out.Sync(), out.Close()); err != nil {
			return nil, err
		}
		files[name] = ref
	}
}
