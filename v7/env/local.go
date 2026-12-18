package env

import (
	"encoding/json"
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

// Qualified reports whether a check of the extension digest passed in the
// environment cache at root (a worker's CacheRoot/environments) for
// platform, on device for an accelerator (its ID, such as xpu:0).
func Qualified(root, digest, platform, device string, inv contract.Inventory) bool {
	records, _ := filepath.Glob(filepath.Join(root, envsDir, "*", ".myce-checks", "*.json"))
	for _, f := range records {
		dir := filepath.Dir(filepath.Dir(f))
		if m, err := readMarker(dir); err != nil || m.Key != filepath.Base(dir) || m.needsWheelCheck() || !m.currentBuild() {
			continue
		}
		var c check
		if b, err := os.ReadFile(f); err != nil || json.Unmarshal(b, &c) != nil || c.Extension != digest {
			continue
		}
		if parts := strings.Split(c.Variant, "/"); len(parts) < 3 || parts[2] != platform {
			continue
		}
		if !fingerprintsMatch(c, inv) {
			continue
		}
		if _, ok := c.Devices[device]; ok && len(c.Devices) == 1 || platform == "cpu" && len(c.Devices) == 0 {
			return true
		}
	}
	return false
}
