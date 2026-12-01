package jobfiles

import (
	"errors"
	"math"
	"path"
	"strings"
)

func relativeName(name string) bool {
	return name != "" && name != "." && name != ".." && !path.IsAbs(name) &&
		path.Clean(name) == name && !strings.HasPrefix(name, "../") && !strings.ContainsAny(name, "\\\x00:")
}

// ValidateManifest checks portable spelling, file/directory collisions and
// total size without touching the filesystem.
func ValidateManifest(files Manifest) (int64, error) {
	names, parents := make(map[string]bool, len(files)), make(map[string]bool)
	var size int64
	for name, ref := range files {
		if !relativeName(name) {
			return 0, errors.New("file manifest requires clean relative names")
		}
		if err := ref.Validate(); err != nil {
			return 0, err
		}
		if ref.SizeBytes > math.MaxInt64-size {
			return 0, errors.New("file manifest size exceeds representable size")
		}
		size += ref.SizeBytes
		key := strings.ToLower(name)
		if names[key] || parents[key] {
			return 0, errors.New("file manifest names collide")
		}
		names[key] = true
		for p := path.Dir(key); p != "." && !parents[p]; p = path.Dir(p) {
			if names[p] {
				return 0, errors.New("file manifest file and directory names collide")
			}
			parents[p] = true
		}
	}
	return size, nil
}

func (m FileManifest) Validate() error {
	_, err := ValidateManifest(m)
	return err
}
