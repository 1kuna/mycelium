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
	f, err := os.Open(dir)
	if err != nil {
		return err
	}
	return errors.Join(f.Sync(), f.Close())
}

func syncDir(root *os.Root, name string) error {
	f, err := root.Open(name)
	if err != nil {
		return err
	}
	return errors.Join(f.Sync(), f.Close())
}

// syncParents syncs name and each of its parents up to the root.
func syncParents(root *os.Root, name string, sync func(*os.Root, string) error) error {
	for ; ; name = filepath.Dir(name) {
		if err := sync(root, name); err != nil || name == "." {
			return err
		}
	}
}

// writeRecord replaces a small file atomically. Durable records are synced
// with their directory before it returns.
func writeRecord(root *os.Root, name string, data []byte, mode os.FileMode, durable bool) error {
	tmp := filepath.Join(filepath.Dir(name), ".record-"+rand.Text()+".tmp")
	f, err := root.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return err
	}
	defer root.Remove(tmp)
	_, err = f.Write(data)
	if err == nil && mode != 0600 {
		err = f.Chmod(mode)
	}
	if err == nil && durable {
		err = f.Sync()
	}
	if err = errors.Join(err, f.Close()); err != nil {
		return err
	}
	if err := root.Rename(tmp, name); err != nil || !durable {
		return err
	}
	return syncDir(root, filepath.Dir(name))
}

func readRecord(root *os.Root, name string, limit int64) ([]byte, error) {
	f, err := OpenRegular(root, name)
	if err != nil {
		return nil, err
	}
	data, err := io.ReadAll(io.LimitReader(f, limit))
	return data, errors.Join(err, f.Close())
}

// mkdirs creates each missing directory of name and refuses a component that
// is anything but a real directory.
func mkdirs(root *os.Root, name string) error {
	if name == "." {
		return nil
	}
	current := ""
	for _, part := range strings.Split(name, string(filepath.Separator)) {
		current = filepath.Join(current, part)
		if err := root.Mkdir(current, 0700); err != nil && !errors.Is(err, os.ErrExist) {
			return err
		}
		if st, err := root.Lstat(current); err != nil {
			return err
		} else if !st.IsDir() {
			return errors.New("parent is not a real directory")
		}
	}
	return nil
}

func removeIfPresent(root *os.Root, name string) error {
	if err := root.Remove(name); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return nil
}

// stat returns the platform stat record and inode change time. The change
// time keeps syscall.Timespec's JSON shape, which on-disk witnesses record.
type timespec struct{ Sec, Nsec int64 }

func stat(info os.FileInfo) (*syscall.Stat_t, timespec, bool) {
	st, ok := info.Sys().(*syscall.Stat_t)
	if !ok {
		return nil, timespec{}, false
	}
	fields := reflect.ValueOf(st).Elem()
	change := fields.FieldByName("Ctim")
	if !change.IsValid() {
		change = fields.FieldByName("Ctimespec")
	}
	if !change.IsValid() {
		return nil, timespec{}, false
	}
	return st, timespec{change.FieldByName("Sec").Int(), change.FieldByName("Nsec").Int()}, true
}

func (t timespec) time() time.Time { return time.Unix(t.Sec, t.Nsec) }

// stage writes src to a fresh temporary name in root, verifies it is ref and
// syncs it. The caller renames or links the result and removes the name.
func stage(ctx context.Context, root *os.Root, ref Ref, src io.Reader) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	name := ".blob-" + rand.Text()
	f, err := root.OpenFile(name, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return "", err
	}
	if err := errors.Join(copyExact(ctx, f, src, ref), f.Sync(), f.Close()); err != nil {
		return "", errors.Join(err, root.Remove(name))
	}
	return name, nil
}

// install is the one blob installation: verified bytes appear under name
// whole, or not at all.
func install(ctx context.Context, root *os.Root, name string, ref Ref, src io.Reader) error {
	tmp, err := stage(ctx, root, ref, src)
	if err != nil {
		return err
	}
	defer root.Remove(tmp)
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := root.Rename(tmp, name); err != nil {
		return err
	}
	return syncDir(root, filepath.Dir(name))
}

// verifyAt hashes a regular file below root.
func verifyAt(ctx context.Context, root *os.Root, name string, ref Ref) error {
	f, err := OpenRegular(root, name)
	if err != nil {
		return err
	}
	return errors.Join(verifyOpen(ctx, f, ref), f.Close())
}
