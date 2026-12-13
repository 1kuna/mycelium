package localfs

import (
	"errors"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"strings"
)

// WriteBudget estimates physical bytes for new files on one filesystem.
type WriteBudget struct {
	block uint64
	Bytes uint64
}

func NewWriteBudget(volume string) (WriteBudget, error) {
	for {
		_, err := os.Stat(volume)
		if !errors.Is(err, os.ErrNotExist) || volume == filepath.Dir(volume) {
			break
		}
		volume = filepath.Dir(volume)
	}
	block, err := AllocationBlockSize(volume)
	if err != nil {
		return WriteBudget{}, err
	}
	if block == 0 {
		return WriteBudget{}, errors.New("filesystem reported a zero allocation block size")
	}
	return WriteBudget{block: block}, nil
}

// Add charges rounded file content, a metadata block, and one block for
// each parent directory the writer might need to create.
func (b *WriteBudget) Add(name string, size uint64) error {
	content := size / b.block
	if size%b.block != 0 {
		content++
	}
	metadata := 1 + uint64(strings.Count(name, "/"))
	room := (math.MaxUint64 - b.Bytes) / b.block
	if metadata > room || content > room-metadata {
		return errors.New("disk write budget exceeds the accounting limit")
	}
	b.Bytes += (content + metadata) * b.block
	return nil
}

// DiskFloor is the MY-58 free-space reserve shared by jobs and queue migration.
func DiskFloor(total uint64) uint64 {
	floor := uint64(40 << 30)
	if runtime.GOOS != "darwin" {
		floor = min(floor, total/4)
	}
	return max(floor, total/100, 256<<20)
}
