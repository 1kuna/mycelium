package env

import (
	"archive/tar"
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
	"slices"
	"strings"
	"time"

	"mycelium/v7/contract"
)

// Shared images. A verified image (a public wheel image or an isolated
// build) runs from any directory, so one machine builds it and others of the
// same HostKind and platform fetch it instead of running the installer. It
// moves only when another machine of that kind is there to use it. The
// canonical form is a tar of the image; its SHA-256, the tree digest,
// identifies the built result. A fetcher keeps the extracted tree only if it
// packs back to the same digest, bit for bit.

const (
	imageFormat = "environment-image-v2"
	imageRoot   = "/myce-shared-environment-image"
	sharesDir   = "image-shares"
	imageConfig = "venv/pyvenv.cfg"
)

// ImageShare publishes and finds built images through the queue. A record
// is either a published image or a want naming the machines of that kind
// that needed the image and found none.
type ImageShare interface {
	ImageRecords
	// Machine names this machine in the wants it records.
	Machine() string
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
	return hash(struct {
		Format, Host, Platform, Key string
		Build                       int
	}{imageFormat, HostKind(), r.Platform, r.Key, imageBuildVersion})
}

// imageTree is the digest of every file, link and mode in the image at dir.
func imageTree(ctx context.Context, dir string) (string, error) {
	return packImage(ctx, dir, io.Discard)
}

// checkImageTree reports an image that changed since it was built.
func checkImageTree(ctx context.Context, dir string, m marker) error {
	tree, err := imageTree(ctx, dir)
	if err == nil && tree != m.Tree {
		err = fmt.Errorf("%w: its files changed since it was built", errDamagedImage)
	}
	return err
}

var errDamagedImage = errors.New("damaged environment image")

// packImage writes the canonical tar of the image at dir to w and returns
// its SHA-256. It names no directory, not even the image's own.
func packImage(ctx context.Context, dir string, w io.Writer) (string, error) {
	sum := sha256.New()
	tw := tar.NewWriter(io.MultiWriter(sum, w))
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
		if h.Name == imageConfig {
			b, err := os.ReadFile(path)
			if err != nil {
				return err
			}
			b = rehome(b, imageRoot)
			h.Size = int64(len(b))
			if err := tw.WriteHeader(h); err != nil {
				return err
			}
			_, err = tw.Write(b)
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
		_, err = io.Copy(tw, f)
		return err
	})
	if err != nil {
		return "", err
	}
	if err := tw.Close(); err != nil {
		return "", err
	}
	return hex.EncodeToString(sum.Sum(nil)), nil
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

// fetchImage installs a published image of this recipe, if one exists,
// at its final path. Otherwise it records that this machine wants it, so
// a machine that has it publishes it on its next use. A missing,
// unreachable or unverifiable publication is a cache miss: the caller
// builds.
func (c *Cache) fetchImage(ctx context.Context, req contract.EnvRequest, logs io.Writer) (marker, bool) {
	if c.images == nil || HostKind() == "" {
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
	if me := c.images.Machine(); !found || !record.Published() && !slices.Contains(record.WantedBy, me) {
		if err := c.images.PutEnvironmentImage(ctx, id, contract.EnvironmentImage{WantedBy: []string{me}}); err != nil && ctx.Err() == nil {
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
	if !m.matches(r) || !m.WheelRecordsChecked || !m.IsolatedBuild {
		return marker{}, errors.New("published marker does not describe this recipe's image")
	}
	hold, err := c.reserveBuild(ctx, uint64(published.Archive.SizeBytes)+m.Bytes)
	if err != nil {
		return marker{}, err
	}
	if hold != nil {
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
	image := filepath.Join(stage, "image")
	if err := unpackArchive(ctx, archive, image); err != nil {
		return marker{}, err
	}
	if err := os.Remove(archive); err != nil {
		return marker{}, err
	}
	tree, err := imageTree(ctx, image)
	if err != nil {
		return marker{}, err
	}
	if tree != published.Tree || tree != m.Tree {
		return marker{}, fmt.Errorf("installed image packs to %s, not the published %s", short(tree), short(published.Tree))
	}
	if err := checkWheelRecords(ctx, image, m); err != nil {
		return marker{}, err
	}
	m.Bytes = treeBytes(image)
	if err := c.publishImageTree(ctx, image, m, logs); err != nil {
		return marker{}, err
	}
	c.recordBytes(r.Key, m.Bytes)
	return m, nil
}

// offerImage publishes a ready image when another machine of this kind
// needs it or is there to need it later, in the background and one image at
// a time, so the job using it starts at once.
func (c *Cache) offerImage(r contract.EnvironmentRecipe, m marker) {
	if c.images == nil || HostKind() == "" {
		return
	}
	c.mu.Lock()
	if c.offering[m.Key] {
		c.mu.Unlock()
		return
	}
	c.offering[m.Key] = true
	c.inUse[m.Key]++
	c.mu.Unlock()
	go func() {
		c.shareSlot <- struct{}{}
		defer func() {
			<-c.shareSlot
			c.mu.Lock()
			delete(c.offering, m.Key)
			c.mu.Unlock()
			c.Release(m.Key)
		}()
		if err := c.offer(context.Background(), r, m); err != nil {
			log.Printf("worker: environment %s: image not shared: %v", short(m.Key), err)
		}
	}()
}

func (c *Cache) offer(ctx context.Context, r contract.EnvironmentRecipe, m marker) error {
	id := sharedImageID(r)
	record, _, err := c.images.GetEnvironmentImage(ctx, id)
	peer := func(machine string) bool { return machine != c.images.Machine() }
	if err != nil || record.Published() || !slices.ContainsFunc(record.WantedBy, peer) {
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
	hold, err := c.reserveBuild(ctx, m.Bytes)
	if err != nil {
		return contract.FileRef{}, "", err
	}
	if hold != nil {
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
	tree, err := packImage(ctx, dir, z)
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
