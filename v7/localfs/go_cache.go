package localfs

import (
	"io"
	"os"
	"path/filepath"

	"golang.org/x/mod/sumdb/dirhash"
)

// GoCacheSeed lives and is evicted with the prepared Go toolchain.
const GoCacheSeed = ".myce-go-stdlib"

// GoCacheSum checks the complete cache, including the contents of compiled
// archives. Go itself assumes a cache entry with the right size is intact.
func GoCacheSum(dir string) string {
	names, err := dirhash.DirFiles(dir, "")
	if err != nil || len(names) == 0 {
		return ""
	}
	sum, err := dirhash.Hash1(names, func(name string) (io.ReadCloser, error) {
		path := filepath.Join(dir, name)
		info, err := os.Lstat(path)
		if err != nil || !info.Mode().IsRegular() {
			return nil, os.ErrInvalid
		}
		return os.Open(path)
	})
	if err != nil {
		return ""
	}
	return sum
}
