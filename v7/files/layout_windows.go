package files

import (
	"context"
	"errors"
	"os"

	"mycelium/v7/localfs"
)

// Windows offers data volumes. Native control placement is qualified on
// the Linux or macOS machine running the queue.
func storageMount(_ context.Context, dir *os.File, r StorageRoot, _ uint64) (string, error) {
	if r.Role != "offer" {
		return "", errors.New("control layout qualification requires Linux or macOS")
	}
	if err := localfs.CheckDataDrive(dir.Name()); err != nil {
		return "", err
	}
	return localfs.Volume(dir.Name())
}
