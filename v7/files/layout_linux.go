package files

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"strconv"
	"strings"

	"golang.org/x/sys/unix"
)

// Match the descriptor's mount, including bind mounts. Record the source
// and full device ancestry, not only the partition visible to statfs.
func storageMount(ctx context.Context, dir *os.File, r StorageRoot, _ uint64) (string, error) {
	var st unix.Statx_t
	if err := unix.Statx(int(dir.Fd()), "", unix.AT_EMPTY_PATH, unix.STATX_MNT_ID, &st); err != nil {
		return "", err
	}
	data, err := os.ReadFile("/proc/self/mountinfo")
	if err != nil {
		return "", err
	}
	for line := range strings.SplitSeq(string(data), "\n") {
		if !strings.HasPrefix(line, strconv.FormatUint(st.Mnt_id, 10)+" ") {
			continue
		}
		before, after, _ := strings.Cut(line, " - ")
		fields, mount := strings.Fields(before), strings.Fields(after)
		if len(fields) < 6 || len(mount) < 3 {
			break
		}
		if !strings.Contains(","+fields[5]+",", ",rw,") {
			return "", errors.New("storage mount is read-only")
		}
		if r.Role == "share" {
			if mount[0] != "cifs" || !strings.HasPrefix(mount[1], "//") {
				return "", errors.New("need a mounted CIFS share with verified flush semantics")
			}
			return line, nil
		}
		if mount[0] != "ext4" || strings.Contains(mount[2], "nobarrier") || strings.Contains(mount[2], "barrier=0") {
			return "", errors.New("need local ext4 with write barriers")
		}
		device := "/dev/block/" + fields[2]
		parents, err := exec.CommandContext(ctx, "lsblk", "-snbP", "-o", "MAJ:MIN,TYPE,UUID,WWN,SERIAL", device).Output()
		if err != nil || len(parents) == 0 {
			return "", errors.New("cannot resolve block device ancestry")
		}
		if strings.Contains(string(parents), `TYPE="loop"`) {
			if r.Role != "control" {
				return "", errors.New("only control storage can use a loop image")
			}
			loop, err := exec.CommandContext(ctx, "losetup", "-ln", "-O", "DIO,BACK-FILE", device).Output()
			if err != nil {
				return "", err
			}
			direct, path, _ := strings.Cut(strings.TrimSpace(string(loop)), " ")
			if direct != "1" {
				return "", errors.New("control loop requires direct I/O")
			}
			var file unix.Stat_t
			if err := unix.Stat(strings.TrimSpace(path), &file); err != nil || file.Size <= 0 || file.Blocks*512 < file.Size {
				return "", errors.New("control loop must be fully allocated")
			}
			parents = append(parents, loop...)
			parents = fmt.Appendf(parents, "%d:%d", file.Dev, file.Ino)
		}
		return line + string(parents), nil
	}
	return "", errors.New("opened mount is missing")
}
