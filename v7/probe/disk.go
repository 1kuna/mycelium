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
		var st unix.Statfs_t
		if unix.Statfs(root, &st) != nil {
			continue
		}
		id := fmt.Sprintf("%x:%x", st.Fsid.Val[0], st.Fsid.Val[1])
		if i, ok := index[id]; ok {
			out[i].Roots = append(out[i].Roots, root)
			continue
		}
		total := uint64(st.Blocks) * uint64(st.Bsize)
		index[id] = len(out)
		out = append(out, contract.DiskVolume{ID: id, Roots: []string{root}, TotalBytes: total, FreeBytes: uint64(st.Bavail) * uint64(st.Bsize), FloorBytes: Floor(total)})
	}
	return out
}

// Floor is the free space every volume keeps (MY-58): about 40 GiB, and on
// small volumes max(min(40 GiB, total/4), total/100, 256 MiB).
func Floor(total uint64) uint64 {
	return max(min(40<<30, total/4), total/100, 256<<20)
}
