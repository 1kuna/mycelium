package myce

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"golang.org/x/sys/unix"
)

type cleanupMount uint64

func cleanupMountForFD(fd int) (cleanupMount, error) {
	var st unix.Statx_t
	if err := unix.Statx(fd, "", unix.AT_EMPTY_PATH, unix.STATX_MNT_ID, &st); err == nil && st.Mask&unix.STATX_MNT_ID != 0 {
		return cleanupMount(st.Mnt_id), nil
	}
	// Kernels predating STATX_MNT_ID also expose the descriptor's mount ID.
	info, err := os.Open(fmt.Sprintf("/proc/self/fdinfo/%d", fd))
	if err != nil {
		return 0, err
	}
	defer info.Close()
	scanner := bufio.NewScanner(info)
	for scanner.Scan() {
		if value, ok := strings.CutPrefix(scanner.Text(), "mnt_id:"); ok {
			var id cleanupMount
			_, err := fmt.Sscan(value, &id)
			return id, err
		}
	}
	return 0, errors.Join(errors.New("cleanup mount ID unavailable"), scanner.Err())
}

func cleanupMountPoints() ([]string, error) {
	file, err := os.Open("/proc/self/mountinfo")
	if err != nil {
		return nil, err
	}
	defer file.Close()
	return parseCleanupMountInfo(file)
}

func parseCleanupMountInfo(input io.Reader) ([]string, error) {
	var mounts []string
	unescape := strings.NewReplacer(`\040`, " ", `\011`, "\t", `\012`, "\n", `\134`, `\`)
	scanner := bufio.NewScanner(input)
	for scanner.Scan() {
		left, right, ok := strings.Cut(scanner.Text(), " - ")
		fields := strings.Fields(left)
		if !ok || len(fields) < 6 || len(strings.Fields(right)) < 3 || !filepath.IsAbs(fields[4]) {
			return nil, errors.New("invalid cleanup mountinfo")
		}
		mounts = append(mounts, unescape.Replace(fields[4]))
	}
	if len(mounts) == 0 {
		return nil, errors.Join(errors.New("empty cleanup mountinfo"), scanner.Err())
	}
	return mounts, scanner.Err()
}
