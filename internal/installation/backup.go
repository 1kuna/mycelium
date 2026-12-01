package installation

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
)

func newGeneration() string {
	generation := make([]byte, 16)
	_, _ = rand.Read(generation)
	return hex.EncodeToString(generation)
}

func backupPath(generation, path string) string {
	return filepath.Join(filepath.Dir(path), ".Trash", generation+"-"+filepath.Base(path))
}

func keepPrevious(generation string, file backup) error {
	if !file.Exists {
		return nil
	}
	path := backupPath(generation, file.Path)
	if err := privateDirectory(filepath.Dir(path)); err != nil {
		return err
	}
	return publish(Artifact{path, file.Data, file.Mode})
}

func prunePrevious(generation string, files []backup) error {
	var result error
	for _, file := range files {
		if !file.Exists {
			continue
		}
		keep := backupPath(generation, file.Path)
		dir := filepath.Dir(keep)
		entries, err := os.ReadDir(dir)
		if err != nil {
			result = errors.Join(result, err)
			continue
		}
		for _, entry := range entries {
			path := filepath.Join(dir, entry.Name())
			if path == keep || !entry.Type().IsRegular() {
				continue
			}
			prefix, hasSuffix := strings.CutSuffix(entry.Name(), "-"+filepath.Base(file.Path))
			if !hasSuffix || len(prefix) != 32 {
				continue
			}
			if _, err := hex.DecodeString(prefix); err != nil {
				continue
			}
			info, err := entry.Info()
			if err != nil {
				result = errors.Join(result, err)
			} else if info.Mode()&fs.ModeType == 0 && info.Mode().Perm()&0022 == 0 {
				result = errors.Join(result, removeDurable(path))
			}
		}
	}
	return result
}
