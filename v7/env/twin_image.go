package env

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log"
	"os"
	"path/filepath"
	"time"

	"mycelium/v7/contract"
)

// linkTwin makes this recipe's image from one that another project built here
// from the same locked recipe, such as the check of the extension that a job
// runs. Only the key and the files that name the image's own path differ, so
// the rest are hard links to the published files, which nobody writes. A twin
// that can't be linked is a miss: the caller fetches or builds.
func (c *Cache) linkTwin(ctx context.Context, req contract.EnvRequest, logs io.Writer) (marker, bool) {
	r := req.Recipe
	twin, ok := c.holdTwin(r)
	if !ok {
		return marker{}, false
	}
	defer c.Release(twin.Key)
	start := time.Now()
	m, err := c.installTwin(ctx, req, twin, logs)
	if err != nil {
		if ctx.Err() == nil {
			log.Printf("worker: environment %s: image %s of the same recipe not used: %v", short(r.Key), short(twin.Key), err)
		}
		return marker{}, false
	}
	fmt.Fprintf(logs, "environment %s: linked image %s of the same recipe in %s\n",
		short(r.Key), short(twin.Key), time.Since(start).Round(time.Millisecond))
	return m, true
}

// holdTwin finds an image of the same recipe and holds it against eviction.
func (c *Cache) holdTwin(r contract.EnvironmentRecipe) (marker, bool) {
	if !r.IsolatedImage() {
		return marker{}, false
	}
	entries, err := os.ReadDir(filepath.Join(c.root, envsDir))
	if err != nil {
		return marker{}, false
	}
	recipe := RecipeKey(r)
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, entry := range entries {
		m, err := readMarker(c.envDir(entry.Name()))
		if err == nil && m.Key == entry.Name() && m.Key != r.Key && m.RecipeKey == recipe && m.IsolatedBuild && m.WheelRecordsChecked {
			c.inUse[m.Key]++
			return m, true
		}
	}
	return marker{}, false
}

func (c *Cache) installTwin(ctx context.Context, req contract.EnvRequest, twin marker, logs io.Writer) (_ marker, err error) {
	key := req.Recipe.Key
	source, dst := c.envDir(twin.Key), c.envDir(key)
	own := map[string][]byte{} // files that name the image's path
	if err := relocatePython(ctx, source, source, dst, func(path string, b []byte) error {
		own[path] = b
		return nil
	}); err != nil {
		return marker{}, err
	}
	bytes := allocationBytes(0) // the marker
	if err := filepath.WalkDir(source, func(path string, entry fs.DirEntry, err error) error {
		if b, ok := own[path]; ok || err == nil && !entry.Type().IsRegular() {
			bytes = contract.AddBytes(bytes, allocationBytes(uint64(len(b))))
		}
		return errors.Join(err, ctx.Err())
	}); err != nil {
		return marker{}, err
	}
	hold, err := c.reserveBuild(ctx, bytes)
	if err != nil {
		return marker{}, err
	}
	if hold != nil {
		defer hold.Release()
	}
	stage := c.buildStage(key)
	if err := c.cleanPublicBuild(ctx, stage); err != nil {
		return marker{}, err
	}
	defer func() { err = errors.Join(err, os.RemoveAll(stage)) }()
	if err := os.MkdirAll(stage, 0700); err != nil {
		return marker{}, err
	}
	image := filepath.Join(stage, "image")
	if err := linkImage(ctx, source, image, own); err != nil {
		return marker{}, err
	}
	// Refuses files that still name the twin's path, which can be evicted.
	if _, err := packImage(ctx, image, source, io.Discard); err != nil {
		return marker{}, err
	}
	// Damage must not spread. The check of a public image also reads every
	// package file's contents.
	whole := twin
	whole.Public = true
	if err := checkWheelRecords(ctx, image, whole); err != nil {
		return marker{}, err
	}
	m := twin
	m.Key, m.PrepareID = key, ""
	if req.BuildReceipt != nil {
		m.PrepareID = req.BuildReceipt()
	}
	if err := c.publishImageTree(ctx, image, m, logs); err != nil {
		return marker{}, err
	}
	// A later rebuild needs the room the twin's build did. Without that record
	// it only starts from its own estimate.
	c.recordBytes(key, max(c.measuredBytes(key), c.measuredBytes(twin.Key), m.Bytes))
	return m, nil
}

// linkImage makes dst a tree of links to source's files, except for its
// marker and those in own, which get new contents.
func linkImage(ctx context.Context, source, dst string, own map[string][]byte) error {
	type dirMode struct {
		path string
		mode fs.FileMode
	}
	var dirs []dirMode // kept writable until their contents exist
	if err := filepath.WalkDir(source, func(path string, entry fs.DirEntry, err error) error {
		if err := errors.Join(err, ctx.Err()); err != nil {
			return err
		}
		rel, err := filepath.Rel(source, path)
		if err != nil || rel == markerFile {
			return err
		}
		info, err := entry.Info()
		if err != nil {
			return err
		}
		to := filepath.Join(dst, rel)
		if b, ok := own[path]; ok {
			return errors.Join(os.WriteFile(to, b, 0600), os.Chmod(to, info.Mode().Perm()))
		}
		switch {
		case entry.IsDir():
			dirs = append(dirs, dirMode{to, info.Mode().Perm()})
			return os.Mkdir(to, 0700)
		case entry.Type() == fs.ModeSymlink:
			target, err := os.Readlink(path)
			if err != nil {
				return err
			}
			return os.Symlink(target, to)
		}
		return os.Link(path, to)
	}); err != nil {
		return err
	}
	for i := len(dirs) - 1; i >= 0; i-- {
		if err := os.Chmod(dirs[i].path, dirs[i].mode); err != nil {
			return err
		}
	}
	return nil
}
