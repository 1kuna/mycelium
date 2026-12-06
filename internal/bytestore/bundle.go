package bytestore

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
	"slices"
	"strings"
	"syscall"
)

// Bundle is a file tree staged from one identity: a manifest of files, a
// single file, or an archive unpacked to a manifest it produces.
type Bundle struct {
	Key           string // The cache key, independent of where the bytes come from.
	Files         Manifest
	Source        Ref
	Archive       string
	UnpackedBytes int64
	Recovery      json.RawMessage
	LoadManifest  func(context.Context) (Manifest, error) // The source manifest, read only on a cold build.
}

// BundleCache builds bundles under Dir/<key>/data, sharing build and use
// locks with predecessor workers. The callbacks fence each step for its owner.
type BundleCache struct {
	Cache
	Fetch        func(ctx context.Context, name string, ref Ref, dest string) error
	Admit        func(ctx context.Context, bundle Bundle, stage string) (release func(), err error)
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

// AcquireBundle returns the bundle's data directory and holds its use lock
// until release. Only owners of this key wait for its build.
func (c BundleCache) AcquireBundle(ctx context.Context, bundle Bundle) (string, func(), error) {
	if !validHash(bundle.Key) {
		return "", nil, errors.New("file requires lowercase SHA-256 and nonnegative size")
	}
	if err := os.MkdirAll(c.LockDir, 0700); err != nil {
		return "", nil, err
	}
	use, err := c.lock(ctx, bundle.Key+".use", syscall.LOCK_SH, true)
	if err != nil {
		return "", nil, err
	}
	dir, err := c.prepare(ctx, bundle)
	if err != nil {
		return "", nil, errors.Join(err, use.Close())
	}
	return dir, func() { _ = use.Close() }, nil
}

func (c BundleCache) prepare(ctx context.Context, bundle Bundle) (string, error) {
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
		dir, files, err := c.ready(ctx, root, bundle.Key, bundle)
		if err == nil && c.OnReady != nil {
			c.OnReady(true, files)
		}
		return dir, err
	} else if !errors.Is(err, os.ErrNotExist) {
		return "", err
	}
	// Older workers built in a disposable directory under the same build lock.
	if _, err := root.Lstat(bundle.Key + ".partial"); err == nil && c.DiscardTree != nil {
		if err := c.DiscardTree(ctx, filepath.Join(c.Dir, bundle.Key+".partial")); err != nil {
			return "", err
		}
	} else if err != nil && !errors.Is(err, os.ErrNotExist) {
		return "", err
	}
	name, _ := json.Marshal("input-stage:" + bundle.Key)
	stageKey := RefOf(name).SHA256
	stageBuild, err := c.lock(ctx, stageKey+".build", syscall.LOCK_EX, true)
	if err != nil {
		return "", err
	}
	defer stageBuild.Close()
	stage := stageKey + ".partial"
	// A crashed predecessor's reservation no longer owns these bytes; retire
	// it before extraction resets the prefix another admission measures.
	if err := c.withLock(ctx, "admission", func() error { return removeIfPresent(root, stageKey+".reservation") }); err != nil {
		return "", err
	}
	if err := mkdirs(root, stage); err != nil {
		return "", err
	}
	if err := writeRecord(root, filepath.Join(stage, "resume"), []byte(bundle.Key), 0600, true); err != nil {
		return "", err
	}
	if len(bundle.Recovery) != 0 {
		if err := writeRecord(root, filepath.Join(stage, "recovery.json"), bundle.Recovery, 0600, true); err != nil {
			return "", err
		}
	}
	_, err = c.build(ctx, root, stage, bundle, func(files Manifest) error {
		if c.BeforeCommit != nil {
			if err := c.BeforeCommit(ctx); err != nil {
				return err
			}
		}
		if err := c.withLock(ctx, "admission", func() error {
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

// PreparePrivate builds the bundle at an attempt's private path, which the
// attempt owns along with its execution fence.
func (c BundleCache) PreparePrivate(ctx context.Context, bundle Bundle, name string) (string, error) {
	if !validName(name) || filepath.Base(name) != name {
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
	if err := mkdirs(root, name); err != nil {
		return "", err
	}
	return c.build(ctx, root, name, bundle, nil)
}

// build fills stage/data unless stage/ready.json already records it, checks
// it and calls publish.
func (c BundleCache) build(ctx context.Context, root *os.Root, stage string, bundle Bundle, publish func(Manifest) error) (string, error) {
	ready := filepath.Join(stage, "ready.json")
	_, err := readBundle(root, ready)
	if malformed := new(json.SyntaxError); errors.As(err, &malformed) {
		if err := root.Remove(ready); err != nil {
			return "", err
		}
		err = os.ErrNotExist
	}
	if errors.Is(err, os.ErrNotExist) {
		err = c.fill(ctx, root, stage, bundle)
	}
	if err != nil {
		return "", err
	}
	path, files, err := c.ready(ctx, root, stage, bundle)
	if err != nil {
		return "", err
	}
	if bundle.Archive != "" {
		if err := removeIfPresent(root, filepath.Join(stage, "archive")); err != nil {
			return "", err
		}
	}
	if publish != nil {
		err = publish(files)
	}
	return path, err
}

func (c BundleCache) fill(ctx context.Context, root *os.Root, stage string, bundle Bundle) error {
	if bundle.LoadManifest != nil {
		var err error
		if bundle.Files, err = bundle.LoadManifest(ctx); err != nil {
			return err
		}
	}
	data := filepath.Join(stage, "data")
	if bundle.Archive != "" {
		// A discarded extraction must never count toward the reservation.
		if _, err := root.Lstat(data); err == nil {
			if err := c.DiscardTree(ctx, filepath.Join(c.Dir, data)); err != nil {
				return err
			}
		} else if !errors.Is(err, os.ErrNotExist) {
			return err
		}
	}
	if c.Admit != nil {
		release, err := c.Admit(ctx, bundle, filepath.Join(c.Dir, stage))
		if err != nil {
			return err
		}
		defer release()
	}
	if c.BeforeBuild != nil {
		if err := c.BeforeBuild(ctx); err != nil {
			return err
		}
	}
	err := c.unpack(ctx, root, stage, bundle)
	if errors.Is(err, ErrIntegrity) && c.DiscardTree != nil {
		err = errors.Join(err, c.DiscardTree(context.WithoutCancel(ctx), filepath.Join(c.Dir, stage)))
	}
	return err
}

func (c BundleCache) unpack(ctx context.Context, root *os.Root, stage string, bundle Bundle) error {
	data := filepath.Join(stage, "data")
	files := bundle.Files
	switch {
	case len(files) > 0:
		if err := files.Validate(); err != nil {
			return err
		}
		for _, name := range slices.Sorted(maps.Keys(files)) {
			target := filepath.Join(data, name)
			if err := mkdirs(root, filepath.Dir(target)); err != nil {
				return err
			}
			if err := c.fetch(ctx, root, name, target, files[name]); err != nil {
				return err
			}
		}
	case bundle.Archive == "":
		if err := c.fetch(ctx, root, ".", data, bundle.Source); err != nil {
			return err
		}
		files = Manifest{".": bundle.Source}
	default:
		archive := filepath.Join(stage, "archive")
		err := c.fetch(ctx, root, ".", archive, bundle.Source)
		if err == nil {
			err = verifyAt(ctx, root, archive, bundle.Source)
		}
		if err == nil {
			files, err = extract(ctx, root, archive, data, bundle.Archive, bundle.UnpackedBytes)
		}
		if err != nil {
			return err
		}
	}
	if err := c.freeze(ctx, root, data); err != nil {
		return err
	}
	signature, err := TreeSignature(filepath.Join(c.Dir, data), true)
	if err != nil {
		return err
	}
	if err := verifyTree(ctx, root, data, files); err != nil {
		return err
	}
	if err := writeRecord(root, filepath.Join(stage, "verified.json"), []byte(signature), 0600, true); err != nil {
		return err
	}
	record, err := json.Marshal(bundleRecord{files, bundle.Recovery})
	if err != nil {
		return err
	}
	return writeRecord(root, filepath.Join(stage, "ready.json"), record, 0400, true)
}

func (c BundleCache) fetch(ctx context.Context, root *os.Root, name, target string, ref Ref) error {
	if info, err := root.Lstat(target); err == nil && info.Mode().IsRegular() && info.Size() == ref.SizeBytes {
		return verifyAt(ctx, root, target, ref)
	}
	return c.Fetch(ctx, name, ref, filepath.Join(c.Dir, target))
}

func readBundle(root *os.Root, name string) (bundleRecord, error) {
	var record bundleRecord
	data, err := readRecord(root, name, 1<<62)
	if err == nil {
		err = json.Unmarshal(data, &record)
	}
	return record, err
}

// ready checks a built bundle against its record. A tree whose signature
// still matches its witness is not hashed again.
func (c BundleCache) ready(ctx context.Context, root *os.Root, dir string, bundle Bundle) (string, Manifest, error) {
	record, err := readBundle(root, filepath.Join(dir, "ready.json"))
	if err != nil {
		return "", nil, err
	}
	single := Manifest{".": bundle.Source}
	if record.Files == nil || len(bundle.Files) > 0 && !maps.Equal(bundle.Files, record.Files) ||
		len(bundle.Files) == 0 && bundle.Archive == "" && bundle.LoadManifest == nil && !maps.Equal(record.Files, single) {
		return "", nil, ErrIntegrity
	}
	data := filepath.Join(dir, "data")
	signature, err := TreeSignature(filepath.Join(c.Dir, data), true)
	if err != nil {
		return "", nil, err
	}
	witness := filepath.Join(dir, "verified.json")
	if seen, err := readRecord(root, witness, 256); err != nil || string(seen) != signature {
		if dir == bundle.Key && c.CheckChanged != nil {
			if err := c.CheckChanged(); err != nil {
				return "", nil, err
			}
		}
		if err := verifyTree(ctx, root, data, record.Files); err != nil {
			return "", nil, err
		}
		if err := writeRecord(root, witness, []byte(signature), 0600, true); err != nil {
			return "", nil, err
		}
	}
	now := c.Now()
	if err := root.Chtimes(filepath.Join(dir, "ready.json"), now, now); err != nil {
		return "", nil, err
	}
	return filepath.Join(c.Dir, data), record.Files, nil
}

// verifyTree checks that dir holds exactly files.
func verifyTree(ctx context.Context, root *os.Root, dir string, files Manifest) error {
	if ref, single := files["."]; single && len(files) == 1 {
		return verifyAt(ctx, root, dir, ref)
	}
	if err := files.Validate(); err != nil {
		return err
	}
	seen := 0
	err := fs.WalkDir(root.FS(), dir, func(name string, entry fs.DirEntry, err error) error {
		if err != nil || entry.IsDir() {
			return err
		}
		ref, ok := files[strings.TrimPrefix(name, dir+"/")]
		if !ok {
			return ErrIntegrity
		}
		seen++
		return verifyAt(ctx, root, name, ref)
	})
	if err == nil && seen != len(files) {
		err = ErrIntegrity
	}
	return err
}

// freeze makes the tree read-only, directories last.
func (c BundleCache) freeze(ctx context.Context, root *os.Root, dir string) error {
	progress := ctx.Err
	if c.Progress != nil {
		progress = func() error { return c.Progress(ctx) }
	}
	var dirs []string
	err := fs.WalkDir(root.FS(), dir, func(name string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if err := progress(); err != nil {
			return err
		}
		if entry.IsDir() {
			dirs = append(dirs, name)
			return nil
		}
		info, err := entry.Info()
		if err != nil {
			return err
		}
		if !info.Mode().IsRegular() {
			return ErrIntegrity
		}
		return root.Chmod(name, 0400|info.Mode().Perm()&0111)
	})
	for _, name := range slices.Backward(dirs) {
		if err == nil {
			err = progress()
		}
		if err == nil {
			err = errors.Join(root.Chmod(name, 0500), syncDir(root, name))
		}
	}
	return err
}

// TreeSignature records each entry's inode and change time with its size,
// mode and mtime, in the witness format predecessors wrote.
func TreeSignature(dir string, immutable bool) (string, error) {
	type entry struct {
		Name   string
		Size   int64
		Mode   os.FileMode
		MTime  int64
		Inode  uint64
		Change timespec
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
		st, change, ok := stat(info)
		if !ok {
			return errors.New("bundle change time unavailable")
		}
		if info.Mode()&os.ModeSymlink != 0 || immutable && (!info.IsDir() && !info.Mode().IsRegular() || info.Mode().Perm()&0222 != 0) {
			return ErrIntegrity
		}
		rel, err := filepath.Rel(dir, name)
		entries = append(entries, entry{rel, info.Size(), info.Mode(), info.ModTime().UnixNano(), uint64(st.Ino), change})
		return err
	})
	if err != nil {
		return "", err
	}
	data, err := json.Marshal(entries)
	return RefOf(data).SHA256, err
}

func extract(ctx context.Context, root *os.Root, archive, dir, format string, limit int64) (Manifest, error) {
	f, err := OpenRegular(root, archive)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	var stream io.Reader = reader{ctx, f}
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
	members := tar.NewReader(reader{ctx, stream})
	files := Manifest{}
	for {
		h, err := members.Next()
		if err == io.EOF {
			return files, files.Validate()
		}
		if err != nil {
			return nil, err
		}
		name := strings.TrimSuffix(strings.TrimPrefix(h.Name, "./"), "/")
		if name == "" && h.Typeflag == tar.TypeDir {
			continue
		}
		if !validName(name) {
			return nil, errors.New("invalid bundle member path")
		}
		dest := filepath.Join(dir, name)
		if h.Typeflag == tar.TypeDir {
			if err := mkdirs(root, dest); err != nil {
				return nil, err
			}
			continue
		}
		if h.Typeflag != tar.TypeReg && h.Typeflag != tar.TypeRegA || h.Size < 0 || h.Size > limit {
			return nil, errors.New("invalid bundle member type or size")
		}
		limit -= h.Size
		if err := mkdirs(root, filepath.Dir(dest)); err != nil {
			return nil, err
		}
		out, err := root.OpenFile(dest, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600|os.FileMode(h.Mode)&0111)
		if err != nil {
			return nil, err
		}
		ref, err := Copy(ctx, out, members, h.Size)
		if err := errors.Join(err, out.Sync(), out.Close()); err != nil {
			return nil, err
		}
		files[name] = ref
	}
}
