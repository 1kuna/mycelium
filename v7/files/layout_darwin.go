package files

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"strings"

	"golang.org/x/sys/unix"
)

func storageMount(ctx context.Context, dir *os.File, r StorageRoot, reserve uint64) (string, error) {
	var fs unix.Statfs_t
	if err := unix.Fstatfs(int(dir.Fd()), &fs); err != nil {
		return "", err
	}
	if unix.ByteSliceToString(fs.Fstypename[:]) != "apfs" || r.Role == "share" || fs.Flags&unix.MNT_RDONLY != 0 {
		return "", errors.New("need a local APFS volume")
	}
	device := strings.TrimPrefix(unix.ByteSliceToString(fs.Mntfromname[:]), "/dev/")
	plist, err := exec.CommandContext(ctx, "/usr/sbin/diskutil", "apfs", "list", "-plist").Output()
	if err != nil {
		return "", err
	}
	convert := exec.CommandContext(ctx, "/usr/bin/plutil", "-convert", "json", "-o", "-", "-")
	convert.Stdin = bytes.NewReader(plist)
	data, err := convert.Output()
	if err != nil {
		return "", err
	}
	var inventory struct {
		Containers []struct {
			APFSContainerUUID string
			PhysicalStores    []struct{ DeviceIdentifier, DiskUUID string }
			Volumes           []struct {
				DeviceIdentifier string
				CapacityReserve  uint64
			}
		}
	}
	if err := json.Unmarshal(data, &inventory); err != nil {
		return "", err
	}
	for _, c := range inventory.Containers {
		for _, v := range c.Volumes {
			if v.DeviceIdentifier != device {
				continue
			}
			if c.APFSContainerUUID == "" || len(c.PhysicalStores) == 0 || r.Pool != c.APFSContainerUUID {
				return "", errors.New("pool must match the backing APFS container UUID")
			}
			if r.Role == "control" && v.CapacityReserve < reserve {
				return "", errors.New("control APFS volume needs the full space reserve")
			}
			return fmt.Sprintf("%s:%v:%d", device, c.PhysicalStores, v.CapacityReserve), nil
		}
	}
	return "", errors.New("cannot resolve APFS volume")
}
