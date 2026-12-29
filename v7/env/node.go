package env

import (
	"encoding/json"
	"fmt"
	"path"
	"path/filepath"
	"strings"

	"gopkg.in/yaml.v3"

	"mycelium/v7/contract"
)

const nodeTools = ".myce-node-tools"

// NodeBackend is the installer that owns the named package lock.
func NodeBackend(lock string) string {
	switch path.Base(lock) {
	case "package-lock.json":
		return "npm"
	case "pnpm-lock.yaml":
		return "pnpm"
	case "yarn.lock":
		return "yarn"
	}
	return ""
}

func YarnClassic(lock []byte) bool {
	return strings.Contains(string(lock), "# yarn lockfile v1")
}

func YarnNodeModules(config []byte) bool {
	var settings struct {
		NodeLinker string `yaml:"nodeLinker"`
	}
	return yaml.Unmarshal(config, &settings) == nil && settings.NodeLinker == "node-modules"
}

func nodeInstall(r contract.EnvironmentRecipe, root string) (string, []string, error) {
	var manifest struct{ PackageManager string }
	_ = json.Unmarshal(r.Files["package.json"], &manifest)
	var version, integrity string
	if manifest.PackageManager != "" {
		manager, tag, _ := strings.Cut(manifest.PackageManager, "@")
		version, integrity, _ = strings.Cut(tag, "+")
		if manager != r.Backend || !packageManagerVersion.MatchString(version) {
			return "", nil, fmt.Errorf("package.json must name an exact %s version in packageManager to use %s", r.Backend, path.Base(r.LockFile))
		}
	}
	descriptor := func() string {
		manager := r.Backend + "@" + version
		if integrity != "" {
			manager += "+" + integrity
		}
		return manager
	}
	switch r.Backend {
	case "pnpm":
		var lock struct {
			Version string `yaml:"lockfileVersion"`
		}
		if yaml.Unmarshal(r.Files["pnpm-lock.yaml"], &lock) != nil || lock.Version == "" {
			return "", nil, fmt.Errorf("pnpm-lock.yaml must name a lockfileVersion")
		}
		if version == "" {
			switch major, _, _ := strings.Cut(lock.Version, "."); major {
			case "5":
				version = "7.33.7"
			case "6":
				version = "8.15.9"
			case "9":
				version = "10.33.0"
			default:
				return "", nil, fmt.Errorf("set packageManager in package.json for pnpm lock format %s", lock.Version)
			}
		}
		return descriptor(), []string{"install", "--frozen-lockfile", "--prefer-offline", "--package-import-method=copy",
			"--store-dir", filepath.Join(root, "downloads", "pnpm")}, nil
	case "yarn":
		if YarnClassic(r.Files["yarn.lock"]) {
			if version == "" {
				version = "1.22.22"
			}
			if !strings.HasPrefix(version, "1.") {
				return "", nil, fmt.Errorf("yarn.lock uses Yarn Classic; packageManager must name Yarn 1")
			}
			return descriptor(), []string{"install", "--frozen-lockfile", "--non-interactive",
				"--cache-folder", filepath.Join(root, "downloads", "yarn")}, nil
		}
		var lock struct {
			Metadata struct{ Version int } `yaml:"__metadata"`
		}
		if yaml.Unmarshal(r.Files["yarn.lock"], &lock) != nil || lock.Metadata.Version == 0 {
			return "", nil, fmt.Errorf("yarn.lock must be a Yarn Classic or Berry lock")
		}
		var config struct {
			NodeLinker string `yaml:"nodeLinker"`
			YarnPath   string `yaml:"yarnPath"`
		}
		if yaml.Unmarshal(r.Files[".yarnrc.yml"], &config) != nil {
			return "", nil, fmt.Errorf(".yarnrc.yml must be valid YAML")
		}
		if config.NodeLinker != "node-modules" {
			return "", nil, fmt.Errorf("locked Yarn Berry runs require nodeLinker: node-modules in .yarnrc.yml")
		}
		if version == "" {
			switch {
			case lock.Metadata.Version == 4:
				version = "2.4.3"
			case lock.Metadata.Version == 6:
				version = "3.8.7"
			case lock.Metadata.Version == 8 || config.YarnPath != "":
				version = "4.19.0"
			default:
				return "", nil, fmt.Errorf("set packageManager in package.json for Yarn lock format %d", lock.Metadata.Version)
			}
		}
		if strings.HasPrefix(version, "1.") {
			return "", nil, fmt.Errorf("yarn.lock uses Yarn Berry; packageManager must name Yarn 2 or newer")
		}
		return descriptor(), []string{"install", "--immutable"}, nil
	}
	return "", nil, fmt.Errorf("unsupported Node package manager %q", r.Backend)
}
