package probe

import (
	"fmt"

	"golang.org/x/sys/unix"

	"mycelium/v7/contract"
)

// volumes reads each distinct volume under the worker's roots.
func volumes(roots []string) []contract.DiskVolume {
	var out []contract.DiskVolume
	index := map[string]int{}
	for _, root := range roots {
		if root == "" {
			continue
		}
		vol, err := Volume(root)
		if err != nil {
			continue
		}
		if i, ok := index[vol.ID]; ok {
			out[i].Roots = append(out[i].Roots, root)
			continue
		}
		index[vol.ID] = len(out)
		out = append(out, vol)
	}
	return out
}

// Volume identifies the filesystem and measures the usable bytes at root.
func Volume(root string) (contract.DiskVolume, error) {
	var st unix.Statfs_t
	if err := unix.Statfs(root, &st); err != nil {
		return contract.DiskVolume{}, err
	}
	total := uint64(st.Blocks) * uint64(st.Bsize)
	return contract.DiskVolume{
		ID: fmt.Sprintf("%x:%x", st.Fsid.Val[0], st.Fsid.Val[1]), Roots: []string{root},
		TotalBytes: total, FreeBytes: uint64(st.Bavail) * uint64(st.Bsize), FloorBytes: Floor(total),
	}, nil
}

// Floor is the free space every volume keeps (MY-58): about 40 GiB, and on
// small volumes max(min(40 GiB, total/4), total/100, 256 MiB).
func Floor(total uint64) uint64 {
	return max(min(40<<30, total/4), total/100, 256<<20)
}
