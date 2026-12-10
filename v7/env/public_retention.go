package env

import (
	"os"
	"path/filepath"

	"mycelium/v7/contract"
)

// PublicRetention observes the public cache at deletion time. The caller
// still holds the activated environment, including when recovery adopted it.
func PublicRetention(root, key string) []string {
	if !wheelDigest.MatchString(key) {
		return nil
	}
	root = filepath.Join(root, PublicCacheDir)
	m, err := readMarker(filepath.Join(root, envsDir, key))
	if err != nil || m.Key != key || !m.Public {
		return nil
	}
	retained := []string{contract.RetainedPublicEnvironment}
	for _, digest := range m.DirectWheelDigests {
		if wheelDigest.MatchString(digest) {
			info, err := os.Lstat(filepath.Join(root, publicWheelDir, digest))
			if err == nil && info.Mode().IsRegular() {
				return append(retained, contract.RetainedPublicDownloads)
			}
		}
	}
	return retained
}
