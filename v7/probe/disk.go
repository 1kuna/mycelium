package probe

import (
	"mycelium/v7/contract"
	"mycelium/v7/localfs"
)

// volumes reads each distinct volume under the worker's roots.
func volumes(roots []string) []contract.DiskVolume {
	var out []contract.DiskVolume
	index := map[string]int{}
	for _, root := range roots {
		if root == "" {
			continue
		}
		id, err := localfs.Volume(root)
		if err != nil {
			continue
		}
		if i, ok := index[id]; ok {
			out[i].Roots = append(out[i].Roots, root)
			continue
		}
		free, total, err := localfs.Usage(root)
		if err != nil {
			continue
		}
		index[id] = len(out)
		out = append(out, contract.DiskVolume{ID: id, Roots: []string{root}, TotalBytes: total, FreeBytes: free, FloorBytes: Floor(total)})
	}
	return out
}

// Floor is the free space every volume keeps (MY-58): about 40 GiB, and on
// small volumes max(min(40 GiB, total/4), total/100, 256 MiB).
func Floor(total uint64) uint64 {
	return max(min(40<<30, total/4), total/100, 256<<20)
}
