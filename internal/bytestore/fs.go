package bytestore

import (
	"context"
	"crypto/rand"
	"errors"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"syscall"
	"time"
)

// SyncDir makes a directory's entries durable.
func SyncDir(dir string) error {
	root, err := os.OpenRoot(dir)
	if err != nil {
		return err
	}
	defer root.Close()
	return syncDir(root, ".")
}

func syncDir(root *os.Root, name string) (err error) {
	dir, err := root.Open(name)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, dir.Close()) }()
	return dir.Sync()
}

// syncUp syncs name and every directory above it within root.
func syncUp(root *os.Root, name string, sync func(*os.Root, string) error) error {
	for {
		if err := sync(root, name); err != nil {
			return err
		}
		if name == "." {
			return nil
		}
		name = filepath.Dir(name)
	}
}

func tempName(prefix string) string { return prefix + rand.Text() }

// writeRecord replaces a small file atomically. A durable record is synced
// with its directory before writeRecord returns.
func writeRecord(root *os.Root, name string, data []byte, mode os.FileMode, durable bool) (err error) {
	tmp := filepath.Join(filepath.Dir(name), tempName(".record-")+".tmp")
	defer root.Remove(tmp)
	f, err := root.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_EXCL, mode)
	if err != nil {
		return err
	}
	_, werr := f.Write(data)
	if werr == nil && durable {
		werr = f.Sync()
	}
	if err = errors.Join(werr, f.Close()); err == nil {
		err = root.Chmod(tmp, mode) // OpenFile's mode passes through the umask.
	}
	if err == nil {
		err = root.Rename(tmp, name)
	}
	if err == nil && durable {
		err = syncDir(root, filepath.Dir(name))
	}
	return err
}

// readRecord reads at most limit bytes of a regular file below root.
func readRecord(root *os.Root, name string, limit int64) ([]byte, error) {
	f, err := OpenRegular(root, name)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	return io.ReadAll(io.LimitReader(f, limit))
}

// mkdirs creates each missing directory of name and refuses any component
// that is not a real directory.
func mkdirs(root *os.Root, name string) error {
	if name == "." {
		return nil
	}
	parts := strings.Split(name, string(filepath.Separator))
	for i := range parts {
		dir := filepath.Join(parts[:i+1]...)
		err := root.Mkdir(dir, 0700)
		if errors.Is(err, os.ErrExist) {
			var info os.FileInfo
			if info, err = root.Lstat(dir); err == nil && !info.IsDir() {
				err = errors.New("parent is not a real directory")
			}
		}
		if err != nil {
			return err
		}
	}
	return nil
}

// made opens dir as a root, creating it first if needed.
func made(dir string) (*os.Root, error) {
	if err := os.MkdirAll(dir, 0700); err != nil {
		return nil, err
	}
	return os.OpenRoot(dir)
}

func removeIfPresent(root *os.Root, name string) error {
	if err := root.Remove(name); !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return nil
}

// timespec keeps syscall.Timespec's JSON shape, which on-disk witnesses and
// result stamps record.
type timespec struct{ Sec, Nsec int64 }

// statOf returns a file's stat record and inode change time.
func statOf(info os.FileInfo) (*syscall.Stat_t, timespec, bool) {
	st, ok := info.Sys().(*syscall.Stat_t)
	if !ok {
		return nil, timespec{}, false
	}
	for _, field := range []string{"Ctim", "Ctimespec"} { // Linux, Darwin
		if v := reflect.ValueOf(st).Elem().FieldByName(field); v.IsValid() {
			return st, timespec{v.FieldByName("Sec").Int(), v.FieldByName("Nsec").Int()}, true
		}
	}
	return nil, timespec{}, false
}

// changeTime is a file's inode change time, where the platform has one.
func changeTime(info os.FileInfo) (time.Time, bool) {
	_, change, ok := statOf(info)
	return time.Unix(change.Sec, change.Nsec), ok
}

// stage writes src to a fresh temporary name in root, verifies it is ref and
// syncs it. The caller renames or links the result and removes the name.
func stage(ctx context.Context, root *os.Root, ref Ref, src io.Reader) (string, error) {
	if ctx.Err() != nil {
		return "", ctx.Err()
	}
	tmp := tempName(".blob-")
	f, err := root.OpenFile(tmp, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return "", err
	}
	err = copyExact(ctx, f, src, ref)
	if err == nil {
		err = f.Sync()
	}
	if err = errors.Join(err, f.Close()); err != nil {
		root.Remove(tmp)
		return "", err
	}
	return tmp, nil
}

// install is the one blob installation: verified bytes appear under name
// whole, or not at all.
func install(ctx context.Context, root *os.Root, name string, ref Ref, src io.Reader) error {
	tmp, err := stage(ctx, root, ref, src)
	if err != nil {
		return err
	}
	defer root.Remove(tmp)
	if err = ctx.Err(); err == nil {
		err = root.Rename(tmp, name)
	}
	if err == nil {
		err = syncDir(root, filepath.Dir(name))
	}
	return err
}

// verifyAt hashes a regular file below root against ref.
func verifyAt(ctx context.Context, root *os.Root, name string, ref Ref) error {
	f, err := OpenRegular(root, name)
	if err != nil {
		return err
	}
	defer f.Close()
	return verifyOpen(ctx, f, ref)
}
