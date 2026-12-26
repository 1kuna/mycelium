package env

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"

	"mycelium/v7/contract"
)

const (
	wheelUsesDir   = "wheel-uses"
	publicCacheDir = "public"
)

// PublicArchiveRoot is worker-only. Installers receive verified bytes over
// loopback, never write access to shared downloads or partial archives.
func PublicArchiveRoot(root string) string {
	return filepath.Join(root, publicCacheDir, publicWheelDir)
}

// PublicImageRoot is the published tree the process runtime protects from writes.
func PublicImageRoot(root string) string {
	return filepath.Join(root, publicCacheDir, envsDir)
}

// EnvironmentEntryParents holds the published retained environments and images.
func EnvironmentEntryParents(root string) []string {
	return []string{filepath.Join(root, envsDir), PublicImageRoot(root)}
}

// Record before publishing the wheel, so a crash or a later failed wheel
// cannot leave an unaccounted download from this preparation.
func (c *Cache) recordWheelUse(key, digest string) error {
	dir := filepath.Join(c.root, wheelUsesDir, key)
	if err := os.MkdirAll(dir, 0700); err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(dir, digest), nil, 0600)
}

// PublicRetention observes the recorded recipe and wheel identities at
// deletion time, including wheels retained when the environment fell back.
func PublicRetention(root, key string) (retained, artifacts []string, err error) {
	if !wheelDigest.MatchString(key) {
		return nil, nil, nil
	}
	public := filepath.Join(root, publicCacheDir)
	for _, image := range []struct{ root, scope string }{
		{public, contract.RetainedPublicEnvironment},
		{ProjectWheelCache(root), contract.RetainedProjectEnvironment},
	} {
		m, err := readMarker(filepath.Join(image.root, envsDir, key))
		if err == nil && m.Key == key && (m.Public || m.IsolatedBuild) && m.WheelRecordsChecked {
			retained = append(retained, image.scope)
			artifacts = append(artifacts, "environment:sha256:"+key)
		} else if err != nil && !errors.Is(err, fs.ErrNotExist) {
			return nil, nil, err
		}
	}
	root = public
	wheels, err := retainedWheelDigests(root, key)
	if err != nil {
		return nil, nil, err
	}
	if len(wheels) > 0 {
		retained = append(retained, contract.RetainedPublicDownloads)
		for _, digest := range wheels {
			artifacts = append(artifacts, "wheel:sha256:"+digest)
		}
	}
	return retained, artifacts, nil
}

func IsolatedEnvironmentRetained(root, key string) bool {
	if !wheelDigest.MatchString(key) {
		return false
	}
	for _, parent := range []string{PublicImageRoot(root), filepath.Join(ProjectWheelCache(root), envsDir)} {
		m, err := readMarker(filepath.Join(parent, key))
		if err == nil && m.Key == key && m.IsolatedBuild && m.WheelRecordsChecked {
			return true
		}
	}
	return false
}

func retainedWheelDigests(root, key string) ([]string, error) {
	entries, err := os.ReadDir(filepath.Join(root, wheelUsesDir, key))
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return nil, err
	}
	var wheels []string
	for _, entry := range entries {
		digest := entry.Name()
		if !wheelDigest.MatchString(digest) {
			continue
		}
		path := filepath.Join(root, publicWheelDir, digest)
		info, err := os.Lstat(path)
		if errors.Is(err, fs.ErrNotExist) {
			info, err = os.Lstat(path + partialWheel)
		}
		if err != nil && !errors.Is(err, fs.ErrNotExist) {
			return nil, err
		}
		if info != nil && info.Mode().IsRegular() {
			wheels = append(wheels, digest)
		}
	}
	return wheels, nil
}
