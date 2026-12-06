package myce

import (
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"strings"

	"golang.org/x/sys/unix"

	"mycelium/internal/bytestore"
)

// Recognize retired single-file catalog copies by their names and contents.
var retiredModelFile = regexp.MustCompile(`^[0-9a-f]{16}-([0-9a-f]{64})\.model$`)

// Only the single queue on the worker's host can serialize a local unlink
// with accepting new references. Discover the installed sibling, never a
// path supplied by a worker over the API.
func colocatedModelCache(queue ServiceConfig) string {
	path := filepath.Join(filepath.Dir(filepath.Dir(queue.Config)), "worker", "config.json")
	worker, err := ReadServiceConfig(path)
	if err != nil || queue.Queue == "" || worker.Role != "worker" || worker.HostID != queue.HostID ||
		strings.TrimRight(worker.Queue, "/") != strings.TrimRight(queue.Queue, "/") ||
		!filepath.IsAbs(worker.ModelCache) {
		return ""
	}
	return worker.ModelCache
}

func (q *Queue) trimRetiredModelCache(ctx context.Context, root string, kept map[string]bool, revision uint64) error {
	if root == "" {
		return nil
	}
	fd, err := unix.Open(root, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	dir := os.NewFile(uintptr(fd), root)
	defer dir.Close()
	if !modelRootLocalFD(fd) {
		return nil
	}
	markerFD, err := unix.Openat(fd, FormatMarker, unix.O_RDONLY|unix.O_NOFOLLOW|unix.O_NONBLOCK|unix.O_CLOEXEC, 0)
	if err != nil {
		return nil
	}
	marker := os.NewFile(uintptr(markerFD), FormatMarker)
	info, err := marker.Stat()
	var format []byte
	if err == nil && info.Mode().IsRegular() && info.Size() == int64(len(stateFormat)) {
		format, err = io.ReadAll(io.LimitReader(marker, int64(len(stateFormat)+1)))
	}
	marker.Close()
	if err != nil || string(format) != stateFormat {
		return nil
	}
	entries, err := dir.ReadDir(-1)
	if err != nil {
		return err
	}
	for _, entry := range entries {
		if err := ctx.Err(); err != nil {
			return err
		}
		match := retiredModelFile.FindStringSubmatch(entry.Name())
		if match == nil || !entry.Type().IsRegular() || kept[match[1]] {
			continue
		}
		if err := q.unlinkRetiredModel(ctx, fd, entry.Name(), match[1], revision); err != nil {
			return err
		}
	}
	return nil
}

func (q *Queue) unlinkRetiredModel(ctx context.Context, dir int, name, hash string, revision uint64) error {
	fd, err := unix.Openat(dir, name, unix.O_RDONLY|unix.O_NOFOLLOW|unix.O_NONBLOCK|unix.O_CLOEXEC, 0)
	if err != nil {
		return nil // The candidate may have disappeared or been replaced.
	}
	f := os.NewFile(uintptr(fd), name)
	defer f.Close()
	var before unix.Stat_t
	if unix.Fstat(fd, &before) != nil || before.Mode&unix.S_IFMT != unix.S_IFREG || !modelRootLocalFD(fd) {
		return nil
	}
	ref, err := bytestore.Identify(ctx, f)
	if err != nil || ref.SHA256 != hash {
		return ctx.Err()
	}
	// Keep the queue's reference answer valid through unlink. Hashing runs
	// outside q.mu. The final reference and inode checks share the unlink's
	// read lock, so a new reference cannot commit between them.
	q.mu.RLock()
	defer q.mu.RUnlock()
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if q.fileReferenceRevision != revision && q.keptFiles()[hash] {
		return nil
	}
	var current unix.Stat_t
	if unix.Fstatat(dir, name, &current, unix.AT_SYMLINK_NOFOLLOW) != nil ||
		current.Dev != before.Dev || current.Ino != before.Ino || current.Ctim != before.Ctim {
		return nil
	}
	err = unix.Unlinkat(dir, name, 0)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	return err
}
