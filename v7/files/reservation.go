package files

import (
	"context"
	"errors"
	"io/fs"
	"math"
	"os"
	"path/filepath"
	"strings"

	"mycelium/v7/contract"
	"mycelium/v7/localfs"
)

var errReservationOverlap = errors.New("disk reservations overlap")
var errReservationTargetExists = errors.New("disk reservation target must be new")

type diskReservation struct {
	writes []contract.DiskWrite
	total  uint64
}

func newDiskReservation(writes []contract.DiskWrite) (*diskReservation, string, error) {
	if len(writes) == 0 {
		return nil, "", errors.New("disk reservation needs a write target")
	}
	r := &diskReservation{writes: make([]contract.DiskWrite, 0, len(writes))}
	var volume string
	var dev uint64
	for _, write := range writes {
		path, err := filepath.Abs(write.Path)
		if err != nil {
			return nil, "", err
		}
		if _, err := os.Lstat(path); !errors.Is(err, fs.ErrNotExist) {
			return nil, "", errReservationTargetExists
		}
		parent := existing(filepath.Dir(path))
		rel, err := filepath.Rel(parent, path)
		if err != nil {
			return nil, "", err
		}
		parent, err = filepath.EvalSymlinks(parent)
		if err != nil {
			return nil, "", err
		}
		targetDev, err := localfs.Device(parent)
		if err != nil {
			return nil, "", err
		}
		if volume == "" {
			volume, dev = parent, targetDev
		} else if targetDev != dev {
			return nil, "", errors.New("disk reservation targets must share a volume")
		}
		write.Path = filepath.Join(parent, rel)
		for _, other := range r.writes {
			if pathsOverlap(write.Path, other.Path) {
				return nil, "", errReservationOverlap
			}
		}
		if write.Bytes > math.MaxUint64-r.total {
			return nil, "", errors.New("disk reservation is too large")
		}
		r.writes = append(r.writes, write)
		r.total += write.Bytes
	}
	return r, volume, nil
}

func (r *diskReservation) checkNewTargets() error {
	for _, write := range r.writes {
		if _, err := os.Lstat(write.Path); !errors.Is(err, fs.ErrNotExist) {
			return errReservationTargetExists
		}
	}
	return nil
}

func (r *diskReservation) overlaps(other *diskReservation) bool {
	for _, a := range r.writes {
		for _, b := range other.writes {
			if pathsOverlap(a.Path, b.Path) {
				return true
			}
		}
	}
	return false
}

func pathsOverlap(a, b string) bool {
	return a == b || strings.HasPrefix(a, b+string(filepath.Separator)) ||
		strings.HasPrefix(b, a+string(filepath.Separator))
}

func (r *diskReservation) unallocated(ctx context.Context, dev uint64) uint64 {
	var pending uint64
	for _, write := range r.writes {
		left := write.Bytes
		_ = filepath.WalkDir(write.Path, func(path string, entry fs.DirEntry, err error) error {
			if err != nil || ctx.Err() != nil || left == 0 {
				return fs.SkipAll
			}
			if !entry.IsDir() && !entry.Type().IsRegular() {
				return nil
			}
			info, err := entry.Info()
			if err != nil {
				return fs.SkipAll
			}
			device, bytes := localfs.AllocatedBytes(path, info)
			if device != dev {
				if entry.IsDir() {
					return fs.SkipDir
				}
				return nil
			}
			left -= min(left, bytes)
			return nil
		})
		pending += left
	}
	return pending
}
