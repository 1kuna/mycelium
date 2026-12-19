package env

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strings"

	"mycelium/v7/contract"
)

// ReadFolder reads an extension folder, regular files only as in r6.77, and
// registers it: the form POST /api/extensions takes, with its digest.
func ReadFolder(folder string) (contract.Extension, error) {
	files := map[string][]byte{}
	err := filepath.WalkDir(folder, func(p string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		if !d.Type().IsRegular() {
			return errors.New("extension files must be regular (no symlinks)")
		}
		name, err := filepath.Rel(folder, p)
		if err != nil {
			return err
		}
		files[filepath.ToSlash(name)], err = os.ReadFile(p)
		return err
	})
	if err != nil {
		return contract.Extension{}, err
	}
	return Register(contract.Extension{Files: files})
}

// QualifiedExtensions reads all image scopes once, using the same current
// fingerprints and failure precedence as the worker's check-in.
func QualifiedExtensions(root, platform, device string, inv contract.Inventory) map[string]bool {
	cache := NewWithProjectWheels(root, nil, nil, nil, nil)
	result := map[string]bool{}
	for _, key := range cache.Ready(inv) {
		route, ok := strings.CutPrefix(key, "qualified:")
		if !ok {
			continue
		}
		parts := strings.Split(route, "/")
		if len(parts) < 5 || parts[3] != platform {
			continue
		}
		if platform == "cpu" && len(parts) == 5 && parts[4] == "0" ||
			len(parts) == 6 && parts[4] == "1" && parts[5] == device {
			result[parts[0]] = true
		}
	}
	return result
}
