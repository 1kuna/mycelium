package probe

import (
	"mycelium/v7/contract"
	"mycelium/v7/localfs"
)

// volumes reads each distinct volume under the worker's roots.
func volumes(state, cache string) []contract.DiskVolume {
	var out []contract.DiskVolume
	index := map[string]int{}
	for _, root := range []string{state, cache} {
		if root == "" {
			continue
		}
		vol, err := Volume(root)
		if err != nil {
			continue
		}
		vol.StateRoot, vol.CacheRoot = root == state, root == cache
		if i, ok := index[vol.ID]; ok {
			out[i].CacheRoot = true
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
	id, err := localfs.Volume(root)
	if err != nil {
		return contract.DiskVolume{}, err
	}
	free, total, err := localfs.Usage(root)
	if err != nil {
		return contract.DiskVolume{}, err
	}
	// The worker's sweep replaces room and lent with its reservation.
	return contract.DiskVolume{ID: id, Roots: []string{root},
		TotalBytes: total, FreeBytes: free, RoomBytes: free, LentBytes: total}, nil
}
