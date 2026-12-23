package files

import (
	"os"

	"mycelium/v7/localfs"
)

func coldUsage(root *os.Root) (free, total uint64, err error) {
	dir, err := root.Open(".")
	if err != nil {
		return 0, 0, err
	}
	defer dir.Close()
	_, free, total, err = localfs.VolumeUsage(dir)
	return free, total, err
}
