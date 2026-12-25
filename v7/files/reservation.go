package files

import (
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
	writes   []reservationWrite
	receipt  contract.PendingWrite
	finished bool
	noEvict  bool
	ahead    *ahead        // the copy ahead of need it is for
	counting chan struct{} // open until a resumed hold's bytes on disk are first counted
	stored   bool          // what its writer has on disk is also a store entry
}

type reservationWrite struct {
	contract.DiskWrite
	key string
}

func newDiskReservation(writes []contract.DiskWrite) (*diskReservation, string, error) {
	if len(writes) == 0 {
		return nil, "", errors.New("disk reservation needs a write target")
	}
	r := &diskReservation{writes: make([]reservationWrite, 0, len(writes))}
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
		target := filepath.Join(parent, rel)
		key := localfs.ReservationPathKey(parent, target)
		for _, other := range r.writes {
			if pathsOverlap(key, other.key) {
				return nil, "", errReservationOverlap
			}
		}
		if write.Bytes > math.MaxUint64-r.receipt.Remaining {
			return nil, "", errors.New("disk reservation is too large")
		}
		r.writes = append(r.writes, reservationWrite{DiskWrite: write, key: key})
		r.receipt.Remaining += write.Bytes
		r.noEvict = r.noEvict || write.NoEvict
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
			if pathsOverlap(a.key, b.key) {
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

// ownedBy says whether r is what an attempt holds for itself, not for a cache.
func (r *diskReservation) ownedBy(owner contract.AttemptRef) bool {
	return owner.Job != "" && r.receipt.Owner == owner && r.receipt.Content == ""
}

// countedLocked ends the wait for a resumed hold's first count.
func (r *diskReservation) countedLocked() {
	if r.counting != nil {
		close(r.counting)
		r.counting = nil
	}
}
