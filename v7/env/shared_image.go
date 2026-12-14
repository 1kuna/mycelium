package env

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"time"

	"mycelium/v7/contract"
)

// Shared images. A verified image (a public wheel image or an isolated
// build) names its own path only in the files relocatePython rewrites, so
// one machine builds it and others of the same OS, architecture and
// platform fetch it instead of running the installer. It moves only after
// a machine of that kind asked for it. The canonical form
// is a tar of the image with its path replaced by imageRoot; its SHA-256,
// the tree digest, identifies the built result. A fetcher relocates the
// extracted tree to its own path and keeps it only if it packs back to the
// same digest, bit for bit.

const (
	imageFormat = "environment-image-v1"
	imageRoot   = "/myce-shared-environment-image"
	sharesDir   = "image-shares"
)

// ImageShare publishes and finds built images through the queue. A record
// is either a published image or a want: a machine of that kind needed
// the image and found none.
type ImageShare interface {
	ImageRecords
	// Adopt keeps a copy of an archive about to be uploaded in this
	// machine's file cache, so peers can fetch it from here.
	Adopt(ctx context.Context, f *os.File)
}

// ImageRecords moves image archives and their records through the queue.
type ImageRecords interface {
	contract.Transfer
	GetEnvironmentImage(ctx context.Context, id string) (record contract.EnvironmentImage, found bool, err error)
	PutEnvironmentImage(ctx context.Context, id string, record contract.EnvironmentImage) error
}

var errNotRelocatable = errors.New("image is not relocatable")

func sharedImageID(r contract.EnvironmentRecipe) string {
	return hash(struct{ Format, OS, Arch, Platform, Key string }{imageFormat, runtime.GOOS, runtime.GOARCH, r.Platform, r.Key})
}

// packImage writes the canonical tar of the image published at root (read
// from dir) to w and returns its SHA-256. An image that names root anywhere
// relocation does not rewrite is refused: a copy elsewhere would still
// point here.
func packImage(ctx context.Context, dir, root string, w io.Writer) (string, error) {
	rebased := map[string][]byte{}
	if err := relocatePython(ctx, dir, root, imageRoot, func(path string, b []byte) error {
		rebased[path] = b
		return nil
	}); err != nil {
		return "", err
	}
	sum := sha256.New()
	tw := tar.NewWriter(io.MultiWriter(sum, w))
	scan := rootScan{needle: []byte(root)}
	err := filepath.WalkDir(dir, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		rel, err := filepath.Rel(dir, path)
		if err != nil || rel == "." || rel == markerFile {
			return err
		}
		info, err := entry.Info()
		if err != nil {
			return err
		}
		h := &tar.Header{Name: filepath.ToSlash(rel), Mode: int64(info.Mode().Perm()), ModTime: time.Unix(0, 0)}
		switch {
		case entry.IsDir():
			h.Typeflag, h.Name = tar.TypeDir, h.Name+"/"
			return tw.WriteHeader(h)
		case entry.Type()&fs.ModeSymlink != 0:
			target, err := os.Readlink(path)
			if err != nil {
				return err
			}
			if filepath.IsAbs(target) || !filepath.IsLocal(filepath.Join(filepath.Dir(rel), target)) {
				return fmt.Errorf("%w: %s links outside the image", errNotRelocatable, rel)
			}
			h.Typeflag, h.Linkname = tar.TypeSymlink, filepath.ToSlash(target)
			return tw.WriteHeader(h)
		case !entry.Type().IsRegular() || info.Mode()&(fs.ModeSetuid|fs.ModeSetgid) != 0:
			return fmt.Errorf("%w: %s is a special file", errNotRelocatable, rel)
		}
		h.Typeflag = tar.TypeReg
		if b, ok := rebased[path]; ok {
			h.Size = int64(len(b))
			if err := tw.WriteHeader(h); err != nil {
				return err
			}
			_, err := tw.Write(b)
			return err
		}
		f, err := os.Open(path)
		if err != nil {
			return err
		}
		defer f.Close()
		h.Size = info.Size()
		if err := tw.WriteHeader(h); err != nil {
			return err
		}
		scan.tail = scan.tail[:0]
		if _, err := io.Copy(io.MultiWriter(tw, &scan), f); err != nil {
			return err
		}
		if scan.found {
			return fmt.Errorf("%w: %s names the image's own path", errNotRelocatable, rel)
		}
		return nil
	})
	if err != nil {
		return "", err
	}
	if err := tw.Close(); err != nil {
		return "", err
	}
	return hex.EncodeToString(sum.Sum(nil)), nil
}

// rootScan finds needle in a stream written in pieces.
type rootScan struct {
	needle, tail []byte
	found        bool
}

func (s *rootScan) Write(p []byte) (int, error) {
	if !s.found {
		buf := append(s.tail, p...)
		s.found = bytes.Contains(buf, s.needle)
		keep := min(len(buf), len(s.needle)-1)
		s.tail = append(make([]byte, 0, keep), buf[len(buf)-keep:]...)
	}
	return len(p), nil
}

// unpackImage extracts a canonical tar into the new directory dir. Only
// directories, regular files and links that stay inside dir are accepted.
func unpackImage(ctx context.Context, r io.Reader, dir string) error {
	if err := os.Mkdir(dir, 0700); err != nil {
		return err
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		return err
	}
	defer root.Close()
	type dirMode struct {
		name string
		mode fs.FileMode
	}
	var dirs []dirMode // kept writable until their contents exist
	tr := tar.NewReader(r)
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		h, err := tr.Next()
		if errors.Is(err, io.EOF) {
			for i := len(dirs) - 1; i >= 0; i-- {
				if err := root.Chmod(dirs[i].name, dirs[i].mode); err != nil {
					return err
				}
			}
			return nil
		}
		if err != nil {
			return err
		}
		name := filepath.FromSlash(strings.TrimSuffix(h.Name, "/"))
		mode := fs.FileMode(h.Mode) & fs.ModePerm
		if !filepath.IsLocal(name) || name == markerFile {
			return fmt.Errorf("image entry %q is outside the image", h.Name)
		}
		switch h.Typeflag {
		case tar.TypeDir:
			err = root.Mkdir(name, 0700)
			dirs = append(dirs, dirMode{name, mode})
		case tar.TypeSymlink:
			target := filepath.FromSlash(h.Linkname)
			if filepath.IsAbs(target) || !filepath.IsLocal(filepath.Join(filepath.Dir(name), target)) {
				return fmt.Errorf("image link %q leaves the image", h.Name)
			}
			err = root.Symlink(target, name)
		case tar.TypeReg:
			var f *os.File
			f, err = root.OpenFile(name, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
			if err == nil {
				_, err = io.Copy(f, tr)
				err = errors.Join(err, f.Close())
			}
			if err == nil {
				err = root.Chmod(name, mode)
			}
		default:
			return fmt.Errorf("image entry %q has an unsupported type", h.Name)
		}
		if err != nil {
			return err
		}
	}
}

func unpackArchive(ctx context.Context, archive, dir string) error {
	f, err := os.Open(archive)
	if err != nil {
		return err
	}
	defer f.Close()
	z, err := gzip.NewReader(f)
	if err != nil {
		return err
	}
	return unpackImage(ctx, z, dir)
}

// The kernel reads at most this much of a script's first line. Relocation
// can lengthen a launcher's interpreter path past it.
const shebangLimit = 255

func shebangsFit(image string) error {
	entries, err := os.ReadDir(filepath.Join(image, "venv", "bin"))
	if err != nil {
		return err
	}
	for _, entry := range entries {
		if !entry.Type().IsRegular() {
			continue
		}
		f, err := os.Open(filepath.Join(image, "venv", "bin", entry.Name()))
		if err != nil {
			return err
		}
		head := make([]byte, shebangLimit+1)
		n, _ := io.ReadFull(f, head)
		f.Close()
		head = head[:n]
		if bytes.HasPrefix(head, []byte("#!")) && !bytes.Contains(head, []byte("\n")) {
			return fmt.Errorf("%w: launcher %s needs a longer first line than the kernel reads", errNotRelocatable, entry.Name())
		}
	}
	return nil
}

// fetchImage installs a published image of this recipe, if one exists,
// at its final path. Otherwise it records that a machine of this kind
// wants it, so the next machine that uses it publishes it. A missing,
// unreachable or unverifiable publication is a cache miss: the caller
// builds.
func (c *Cache) fetchImage(ctx context.Context, req contract.EnvRequest, logs io.Writer) (marker, bool) {
	if c.images == nil {
		return marker{}, false
	}
	r := req.Recipe
	id := sharedImageID(r)
	record, found, err := c.images.GetEnvironmentImage(ctx, id)
	if err != nil {
		if ctx.Err() == nil {
			log.Printf("worker: environment %s: shared image lookup failed: %v", short(r.Key), err)
		}
		return marker{}, false
	}
	if record.Published() {
		start := time.Now()
		m, err := c.installImage(ctx, req, record, logs)
		if err == nil {
			fmt.Fprintf(logs, "environment %s: fetched verified image %s (%d bytes) in %s\n",
				short(r.Key), short(record.Tree), record.Archive.SizeBytes, time.Since(start).Round(time.Millisecond))
			return m, true
		}
		if ctx.Err() != nil {
			return marker{}, false
		}
		log.Printf("worker: environment %s: shared image %s not used: %v", short(r.Key), short(record.Tree), err)
	}
	c.mu.Lock()
	c.wanted[id] = true
	c.mu.Unlock()
	if !found {
		if err := c.images.PutEnvironmentImage(ctx, id, contract.EnvironmentImage{}); err != nil && ctx.Err() == nil {
			log.Printf("worker: environment %s: could not ask for a shared image: %v", short(r.Key), err)
		}
	}
	return marker{}, false
}

func (c *Cache) installImage(ctx context.Context, req contract.EnvRequest, published contract.EnvironmentImage, logs io.Writer) (_ marker, err error) {
	r := req.Recipe
	var m marker
	if err := json.Unmarshal(published.Marker, &m); err != nil {
		return marker{}, err
	}
	if m.Key != r.Key || !m.WheelRecordsChecked || m.IsolatedBuild != r.IsolatedImage() || !m.IsolatedBuild && !m.Public {
		return marker{}, errors.New("published marker does not describe this recipe's image")
	}
	if c.sweep != nil {
		hold, err := c.sweep.Need(ctx, c.root, uint64(published.Archive.SizeBytes)+m.Bytes)
		if err != nil {
			return marker{}, err
		}
		defer hold.Release()
	}
	stage := filepath.Join(c.root, publicBuilds, r.Key)
	if err := c.cleanPublicBuild(ctx, stage); err != nil {
		return marker{}, err
	}
	defer func() { err = errors.Join(err, os.RemoveAll(stage)) }()
	archive := filepath.Join(stage, "image.tar.gz")
	if err := c.images.Get(ctx, published.Archive, archive); err != nil {
		return marker{}, err
	}
	image, dst := filepath.Join(stage, "image"), c.envDir(r.Key)
	if err := unpackArchive(ctx, archive, image); err != nil {
		return marker{}, err
	}
	if err := os.Remove(archive); err != nil {
		return marker{}, err
	}
	if err := relocatePython(ctx, image, imageRoot, dst, overwrite); err != nil {
		return marker{}, err
	}
	if err := shebangsFit(image); err != nil {
		return marker{}, err
	}
	tree, err := packImage(ctx, image, dst, io.Discard)
	if err != nil {
		return marker{}, err
	}
	if tree != published.Tree {
		return marker{}, fmt.Errorf("installed image packs to %s, not the published %s", short(tree), short(published.Tree))
	}
	if err := checkWheelRecords(ctx, image, m); err != nil {
		return marker{}, err
	}
	m.Bytes = treeBytes(image)
	if err := c.shareFiles(ctx, image, r.Key, logs); err != nil {
		return marker{}, err
	}
	b, err := json.Marshal(m)
	if err != nil {
		return marker{}, err
	}
	if err := writeFile(filepath.Join(image, markerFile), b); err != nil {
		return marker{}, err
	}
	if err := os.MkdirAll(filepath.Dir(dst), 0700); err != nil {
		return marker{}, err
	}
	if err := c.publishEnvironment(ctx, image, func() error { return os.Rename(image, dst) }); err != nil {
		return marker{}, err
	}
	c.recordBytes(r.Key, m.Bytes)
	return m, nil
}

// offerImage publishes a ready image when another machine of this kind
// has asked for it, in the background and one image at a time, so the
// job using it starts at once. An image nobody asked for never moves.
func (c *Cache) offerImage(r contract.EnvironmentRecipe, m marker) {
	if c.images == nil {
		return
	}
	select {
	case c.shareSlot <- struct{}{}:
	default:
		return // another offer is running; a later use asks again
	}
	c.holdPublic(m.Key)
	go func() {
		defer func() { <-c.shareSlot }()
		defer c.Release(m.Key)
		if err := c.offer(context.Background(), r, m); err != nil {
			log.Printf("worker: environment %s: image not shared: %v", short(m.Key), err)
		}
	}()
}

func (c *Cache) offer(ctx context.Context, r contract.EnvironmentRecipe, m marker) error {
	id := sharedImageID(r)
	c.mu.Lock()
	mine := c.wanted[id]
	c.mu.Unlock()
	record, found, err := c.images.GetEnvironmentImage(ctx, id)
	if err != nil || !found || record.Published() || mine {
		return err
	}
	start := time.Now()
	ref, tree, err := c.publishImage(ctx, r, m)
	if err == nil {
		log.Printf("worker: environment %s: shared image %s (%d of %d bytes) in %s",
			short(m.Key), short(tree), ref.SizeBytes, m.Bytes, time.Since(start).Round(time.Millisecond))
	}
	return err
}

func (c *Cache) publishImage(ctx context.Context, r contract.EnvironmentRecipe, m marker) (_ contract.FileRef, _ string, err error) {
	dir := c.envDir(m.Key)
	if c.sweep != nil {
		hold, err := c.sweep.Need(ctx, c.root, m.Bytes)
		if err != nil {
			return contract.FileRef{}, "", err
		}
		defer hold.Release()
	}
	if err := os.MkdirAll(filepath.Join(c.root, sharesDir), 0700); err != nil {
		return contract.FileRef{}, "", err
	}
	f, err := os.CreateTemp(filepath.Join(c.root, sharesDir), m.Key+"-*.tar.gz")
	if err != nil {
		return contract.FileRef{}, "", err
	}
	defer func() { err = errors.Join(err, f.Close(), os.Remove(f.Name())) }()
	z, err := gzip.NewWriterLevel(f, gzip.BestSpeed)
	if err != nil {
		return contract.FileRef{}, "", err
	}
	tree, err := packImage(ctx, dir, dir, z)
	if err == nil {
		err = z.Close()
	}
	if err != nil {
		return contract.FileRef{}, "", err
	}
	c.images.Adopt(ctx, f)
	ref, err := c.images.Put(ctx, f)
	if err != nil {
		return contract.FileRef{}, "", err
	}
	b, err := json.Marshal(m)
	if err != nil {
		return contract.FileRef{}, "", err
	}
	return ref, tree, c.images.PutEnvironmentImage(ctx, sharedImageID(r), contract.EnvironmentImage{Archive: ref, Tree: tree, Marker: b})
}

// clearShares removes archives a stopped worker left behind.
func (c *Cache) clearShares() error { return os.RemoveAll(filepath.Join(c.root, sharesDir)) }
