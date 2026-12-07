package release

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"mycelium/internal/myce"
)

// WriteManifest signs a verified native assembly on the publisher.
func WriteManifest(dir, version, key, commit, receipt, receiptHash string) error {
	m, err := verifiedAssembly(dir, version, commit, receipt, receiptHash)
	if err != nil {
		return err
	}
	data, err := myce.SignRelease(m, key)
	if err != nil {
		return err
	}
	if err = os.WriteFile(filepath.Join(dir, "release.json"), data, 0644); err != nil {
		return err
	}
	var checksums strings.Builder
	for _, a := range m.Artifacts {
		fmt.Fprintf(&checksums, "%s  %s\n", a.SHA256, a.File)
	}
	return os.WriteFile(filepath.Join(dir, "SHA256SUMS"), []byte(checksums.String()), 0644)
}
