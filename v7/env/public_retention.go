package env

import (
	"os"
	"path/filepath"
	"strings"

	"mycelium/v7/contract"
)

// PublicRetention observes the public cache at deletion time. The caller
// still holds the activated environment, including when recovery adopted it.
func PublicRetention(root, key string) []string {
	if !wheelDigest.MatchString(key) {
		return nil
	}
	c := newCacheAt(filepath.Join(root, PublicCacheDir), nil, nil)
	m, err := readMarker(c.envDir(key))
	if err != nil || m.Key != key || !m.Public {
		return nil
	}
	retained := []string{contract.RetainedPublicEnvironment}
	downloads := filepath.Join(c.root, uvDownloadsKey)
	entries, _ := os.ReadDir(downloads)
	for _, entry := range entries {
		// uv's interpreter and index metadata can exist before any
		// wheel is downloaded. Its archive store holds package payloads.
		if entry.IsDir() && strings.HasPrefix(entry.Name(), "archive-v") {
			if payloads, _ := os.ReadDir(filepath.Join(downloads, entry.Name())); len(payloads) > 0 {
				return append(retained, contract.RetainedPublicDownloads)
			}
		}
	}
	for _, digest := range m.DirectWheelDigests {
		if wheelDigest.MatchString(digest) {
			info, err := os.Lstat(filepath.Join(c.root, publicWheelDir, digest))
			if err == nil && info.Mode().IsRegular() {
				return append(retained, contract.RetainedPublicDownloads)
			}
		}
	}
	return retained
}
