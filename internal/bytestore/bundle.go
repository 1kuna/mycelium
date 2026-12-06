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
// single file, or an archive unpacked to the manifest it produces.
type Bundle struct {
	Key           string // The cache key, independent of where the bytes come from.
	Files         Manifest
	Source        Ref
	Archive       string
	UnpackedBytes int64
	Recovery      json.RawMessage
	LoadManifest  func(context.Context) (Manifest, error) // The source manifest, read only on a cold build.
}

// BundleCache builds bundles in Dir. A built bundle is Dir/<key> holding
// data/ (read-only), ready.json (its manifest) and verified.json (a witness
// of the tree when it was last hashed). Build and use locks, stage names and
// reservations are shared on disk with predecessor workers.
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

// AcquireBundle returns the bundle's data directory, holding its use lock
// until release. Only owners of this key wait for its build.
func (c BundleCache) AcquireBundle(ctx context.Context, bundle Bundle) (string, func(), error) {
	if !validHash(bundle.Key) {
		return "", nil, errBadRef
	}
	if err := os.MkdirAll(c.LockDir, 0700); err != nil {
		return "", nil, err
	}
	release, err := c.lock(ctx, bundle.Key+".use", syscall.LOCK_SH, true)
	if err != nil {
		return "", nil, err
	}
	data, err := c.shared(ctx, bundle)
	if err != nil {
		release()
		return "", nil, err
	}
	return data, release, nil
}

// shared returns the built bundle, building it under its key's build lock.
func (c BundleCache) shared(ctx context.Context, bundle Bundle) (string, error) {
	release, err := c.lock(ctx, bundle.Key+".build", syscall.LOCK_EX, true)
	if err != nil {
		return "", err
	}
	defer release()
	dir, err := os.OpenRoot(c.Dir)
	if err != nil {
		return "", err
	}
	defer dir.Close()
	switch _, err := dir.Lstat(bundle.Key); {
	case err == nil:
		data, files, err := c.check(ctx, dir, bundle.Key, bundle)
		if err == nil && c.OnReady != nil {
			c.OnReady(true, files)
		}
		return data, err
	case !errors.Is(err, os.ErrNotExist):
		return "", err
	}
	// Older workers built in Dir/<key>.partial under the same build lock.
	switch _, err := dir.Lstat(bundle.Key + ".partial"); {
	case err == nil && c.DiscardTree != nil:
		if err := c.DiscardTree(ctx, filepath.Join(c.Dir, bundle.Key+".partial")); err != nil {
			return "", err
		}
	case err != nil && !errors.Is(err, os.ErrNotExist):
		return "", err
	}
	label, _ := json.Marshal("input-stage:" + bundle.Key)
	stageKey := RefOf(label).SHA256
	releaseStage, err := c.lock(ctx, stageKey+".build", syscall.LOCK_EX, true)
	if err != nil {
		return "", err
	}
	defer releaseStage()
	stage := stageKey + ".partial"
	// A crashed predecessor's reservation no longer owns these bytes. Retire
	// it before extraction resets the prefix another admission measures.
	if err := c.withLock(ctx, "admission", func() error { return removeIfPresent(dir, stageKey+".reservation") }); err != nil {
		return "", err
	}
	records := map[string][]byte{"resume": []byte(bundle.Key)}
	if len(bundle.Recovery) > 0 {
		records["recovery.json"] = bundle.Recovery
	}
	err = mkdirs(dir, stage)
	for _, name := range slices.Sorted(maps.Keys(records)) {
		if err == nil {
			err = writeRecord(dir, filepath.Join(stage, name), records[name], 0600, true)
		}
	}
	if err != nil {
		return "", err
	}
	_, err = c.build(ctx, dir, stage, bundle, func(files Manifest) error {
		if c.BeforeCommit != nil {
			if err := c.BeforeCommit(ctx); err != nil {
				return err
			}
		}
		err := c.withLock(ctx, "admission", func() error {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			return dir.Rename(stage, bundle.Key)
		})
		if err == nil {
			err = syncDir(dir, ".")
		}
		if err == nil && c.OnReady != nil {
			c.OnReady(false, files)
		}
		return err
	})
	if err != nil {
		return "", err
	}
	return filepath.Join(c.Dir, bundle.Key, "data"), nil
}

// PreparePrivate builds the bundle at an attempt's private path name, which
// the attempt owns along with its execution fence.
func (c BundleCache) PreparePrivate(ctx context.Context, bundle Bundle, name string) (string, error) {
	if !validName(name) || strings.Contains(name, "/") {
		return "", errors.New("invalid private input name")
	}
	if err := os.MkdirAll(c.Dir, 0700); err != nil {
		return "", err
	}
	dir, err := os.OpenRoot(c.Dir)
	if err != nil {
		return "", err
	}
	defer dir.Close()
	if err := mkdirs(dir, name); err != nil {
		return "", err
	}
	return c.build(ctx, dir, name, bundle, nil)
}

// build makes stage/data hold the bundle, unless stage/ready.json says it
// does already, checks it and hands its manifest to publish.
func (c BundleCache) build(ctx context.Context, dir *os.Root, stage string, bundle Bundle, publish func(Manifest) error) (string, error) {
	record := filepath.Join(stage, "ready.json")
	_, err := readBundle(dir, record)
	var torn *json.SyntaxError
	if errors.As(err, &torn) {
		err = dir.Remove(record)
		if err == nil {
			err = os.ErrNotExist
		}
	}
	if errors.Is(err, os.ErrNotExist) {
		err = c.fill(ctx, dir, stage, bundle)
	}
	if err != nil {
		return "", err
	}
	data, files, err := c.check(ctx, dir, stage, bundle)
	if err == nil && bundle.Archive != "" {
		err = removeIfPresent(dir, filepath.Join(stage, "archive"))
	}
	if err == nil && publish != nil {
		err = publish(files)
	}
	if err != nil {
		return "", err
	}
	return data, nil
}

// fill admits the bundle's bytes and unpacks them into stage. Damaged bytes
// discard the stage so the next try starts clean.
func (c BundleCache) fill(ctx context.Context, dir *os.Root, stage string, bundle Bundle) error {
	if bundle.LoadManifest != nil {
		files, err := bundle.LoadManifest(ctx)
		if err != nil {
			return err
		}
		bundle.Files = files
	}
	data := filepath.Join(stage, "data")
	if bundle.Archive != "" {
		// A discarded extraction must never count toward the reservation.
		if _, err := dir.Lstat(data); err == nil {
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
	files, err := c.unpack(ctx, dir, stage, bundle)
	if err == nil {
		err = c.seal(ctx, dir, stage, files, bundle.Recovery)
	}
	if errors.Is(err, ErrIntegrity) && c.DiscardTree != nil {
		err = errors.Join(err, c.DiscardTree(context.WithoutCancel(ctx), filepath.Join(c.Dir, stage)))
	}
	return err
}

// unpack writes the bundle's files to stage/data and returns its manifest.
func (c BundleCache) unpack(ctx context.Context, dir *os.Root, stage string, bundle Bundle) (Manifest, error) {
	data := filepath.Join(stage, "data")
	if len(bundle.Files) > 0 {
		if err := bundle.Files.Validate(); err != nil {
			return nil, err
		}
		for _, name := range slices.Sorted(maps.Keys(bundle.Files)) {
			target := filepath.Join(data, name)
			if err := mkdirs(dir, filepath.Dir(target)); err != nil {
				return nil, err
			}
			if err := c.fetch(ctx, dir, name, target, bundle.Files[name]); err != nil {
				return nil, err
			}
		}
		return bundle.Files, nil
	}
	if bundle.Archive == "" {
		return Manifest{".": bundle.Source}, c.fetch(ctx, dir, ".", data, bundle.Source)
	}
	archive := filepath.Join(stage, "archive")
	if err := c.fetch(ctx, dir, ".", archive, bundle.Source); err != nil {
		return nil, err
	}
	if err := verifyAt(ctx, dir, archive, bundle.Source); err != nil {
		return nil, err
	}
	return extract(ctx, dir, archive, data, bundle.Archive, bundle.UnpackedBytes)
}

// seal makes the tree read-only, hashes it against files, then records the
// witness and the manifest, the manifest last.
func (c BundleCache) seal(ctx context.Context, dir *os.Root, stage string, files Manifest, recovery json.RawMessage) error {
	data := filepath.Join(stage, "data")
	if err := c.freeze(ctx, dir, data); err != nil {
		return err
	}
	witness, err := TreeSignature(filepath.Join(c.Dir, data), true)
	if err != nil {
		return err
	}
	if err := verifyTree(ctx, dir, data, files); err != nil {
		return err
	}
	if err := writeRecord(dir, filepath.Join(stage, "verified.json"), []byte(witness), 0600, true); err != nil {
		return err
	}
	record, err := json.Marshal(bundleRecord{Files: files, Recovery: recovery})
	if err != nil {
		return err
	}
	return writeRecord(dir, filepath.Join(stage, "ready.json"), record, 0400, true)
}

// fetch reuses a complete file left by an earlier try once its bytes check
// out, and otherwise asks the caller's source for it.
func (c BundleCache) fetch(ctx context.Context, dir *os.Root, name, target string, ref Ref) error {
	info, err := dir.Lstat(target)
	if err != nil || !info.Mode().IsRegular() || info.Size() != ref.SizeBytes {
		return c.Fetch(ctx, name, ref, filepath.Join(c.Dir, target))
	}
	return verifyAt(ctx, dir, target, ref)
}

func readBundle(dir *os.Root, name string) (bundleRecord, error) {
	var record bundleRecord
	data, err := readRecord(dir, name, 1<<40)
	if err != nil {
		return record, err
	}
	return record, json.Unmarshal(data, &record)
}

// check accepts a built bundle that matches what was asked for. Its tree is
// hashed again only when the witness no longer matches.
func (c BundleCache) check(ctx context.Context, dir *os.Root, built string, bundle Bundle) (string, Manifest, error) {
	record, err := readBundle(dir, filepath.Join(built, "ready.json"))
	if err != nil {
		return "", nil, err
	}
	asked := bundle.Files
	if len(asked) == 0 && bundle.Archive == "" && bundle.LoadManifest == nil {
		asked = Manifest{".": bundle.Source}
	}
	if record.Files == nil || len(asked) > 0 && !maps.Equal(asked, record.Files) {
		return "", nil, ErrIntegrity
	}
	data := filepath.Join(built, "data")
	witness, err := TreeSignature(filepath.Join(c.Dir, data), true)
	if err != nil {
		return "", nil, err
	}
	recorded := filepath.Join(built, "verified.json")
	if seen, err := readRecord(dir, recorded, 256); err != nil || string(seen) != witness {
		if built == bundle.Key && c.CheckChanged != nil {
			if err := c.CheckChanged(); err != nil {
				return "", nil, err
			}
		}
		if err := verifyTree(ctx, dir, data, record.Files); err != nil {
			return "", nil, err
		}
		if err := writeRecord(dir, recorded, []byte(witness), 0600, true); err != nil {
			return "", nil, err
		}
	}
	at := c.Now()
	if err := dir.Chtimes(filepath.Join(built, "ready.json"), at, at); err != nil {
		return "", nil, err
	}
	return filepath.Join(c.Dir, data), record.Files, nil
}

// verifyTree checks that tree holds exactly files: "." names a tree that is
// a single file.
func verifyTree(ctx context.Context, dir *os.Root, tree string, files Manifest) error {
	if single, ok := files["."]; ok && len(files) == 1 {
		return verifyAt(ctx, dir, tree, single)
	}
	if err := files.Validate(); err != nil {
		return err
	}
	unseen := maps.Clone(files)
	err := fs.WalkDir(dir.FS(), tree, func(name string, entry fs.DirEntry, err error) error {
		if err != nil || entry.IsDir() {
			return err
		}
		rel := strings.TrimPrefix(name, tree+"/")
		ref, ok := unseen[rel]
		if !ok {
			return ErrIntegrity
		}
		delete(unseen, rel)
		return verifyAt(ctx, dir, name, ref)
	})
	if err == nil && len(unseen) > 0 {
		return ErrIntegrity
	}
	return err
}

// freeze makes files read-only, keeping execute bits, then directories,
// deepest first, syncing each.
func (c BundleCache) freeze(ctx context.Context, dir *os.Root, tree string) error {
	progress := func() error {
		if c.Progress != nil {
			return c.Progress(ctx)
		}
		return ctx.Err()
	}
	var dirs []string
	err := fs.WalkDir(dir.FS(), tree, func(name string, entry fs.DirEntry, err error) error {
		if err == nil {
			err = progress()
		}
		if err != nil || entry.IsDir() {
			dirs = append(dirs, name)
			return err
		}
		if !entry.Type().IsRegular() {
			return ErrIntegrity
		}
		info, err := entry.Info()
		if err != nil {
			return err
		}
		return dir.Chmod(name, 0400|info.Mode().Perm()&0111)
	})
	for i := len(dirs) - 1; i >= 0 && err == nil; i-- {
		if err = progress(); err == nil {
			err = errors.Join(dir.Chmod(dirs[i], 0500), syncDir(dir, dirs[i]))
		}
	}
	return err
}

// TreeSignature identifies a tree without reading it: each entry's name,
// size, mode, mtime, inode and change time, in the witness format earlier
// releases wrote. immutable refuses anything writable, linked or special.
func TreeSignature(tree string, immutable bool) (string, error) {
	type entry struct {
		Name   string
		Size   int64
		Mode   os.FileMode
		MTime  int64
		Inode  uint64
		Change timespec
	}
	var entries []entry
	err := filepath.WalkDir(tree, func(name string, d os.DirEntry, err error) error {
		var info os.FileInfo
		if err == nil {
			info, err = d.Info()
		}
		if err != nil {
			return err
		}
		mode := info.Mode()
		if mode&os.ModeSymlink != 0 || immutable && (mode&0222 != 0 || !mode.IsDir() && !mode.IsRegular()) {
			return ErrIntegrity
		}
		st, change, ok := statOf(info)
		if !ok {
			return errors.New("bundle change time unavailable")
		}
		rel, err := filepath.Rel(tree, name)
		entries = append(entries, entry{rel, info.Size(), mode, info.ModTime().UnixNano(), uint64(st.Ino), change})
		return err
	})
	if err != nil {
		return "", err
	}
	data, err := json.Marshal(entries)
	return RefOf(data).SHA256, err
}

// extract unpacks a tar or tar.gz archive into a new directory, allowing
// only directories and regular files within limit bytes in total.
func extract(ctx context.Context, dir *os.Root, archive, into, format string, limit int64) (Manifest, error) {
	f, err := OpenRegular(dir, archive)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	var stream io.Reader = reader{ctx, f}
	if format == "tar.gz" {
		unzipped, err := gzip.NewReader(stream)
		if err != nil {
			return nil, err
		}
		defer unzipped.Close()
		stream = unzipped
	} else if format != "tar" {
		return nil, errors.New("unsupported bundle archive format")
	}
	if err := dir.Mkdir(into, 0700); err != nil {
		return nil, err
	}
	members, files := tar.NewReader(reader{ctx, stream}), Manifest{}
	for {
		h, err := members.Next()
		if err == io.EOF {
			return files, files.Validate()
		}
		if err != nil {
			return nil, err
		}
		name := strings.TrimSuffix(strings.TrimPrefix(h.Name, "./"), "/")
		isDir := h.Typeflag == tar.TypeDir
		switch {
		case isDir && name == "":
			continue
		case !validName(name):
			return nil, errors.New("invalid bundle member path")
		case isDir:
			if err := mkdirs(dir, filepath.Join(into, name)); err != nil {
				return nil, err
			}
			continue
		case h.Typeflag != tar.TypeReg && h.Typeflag != tar.TypeRegA || h.Size < 0 || h.Size > limit:
			return nil, errors.New("invalid bundle member type or size")
		}
		limit -= h.Size
		if files[name], err = writeMember(ctx, dir, filepath.Join(into, name), os.FileMode(h.Mode)&0111, members, h.Size); err != nil {
			return nil, err
		}
	}
}

func writeMember(ctx context.Context, dir *os.Root, name string, exec os.FileMode, src io.Reader, size int64) (Ref, error) {
	if err := mkdirs(dir, filepath.Dir(name)); err != nil {
		return Ref{}, err
	}
	out, err := dir.OpenFile(name, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600|exec)
	if err != nil {
		return Ref{}, err
	}
	ref, err := Copy(ctx, out, src, size)
	return ref, errors.Join(err, out.Sync(), out.Close())
}
