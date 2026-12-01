package installation

import (
	"errors"
	"path/filepath"
)

type Layout struct {
	Binary, Config, Credentials, Unit string
	State, Database, Uploads          string
	ModelCache, EnvironmentCache      string
	Checkpoints, Models, Environments string
}

// PlanLayout resolves the default paths for a new local installation. The
// installer of an existing service must use its saved paths.
func PlanLayout(platform, role, home, root, nas string) (Layout, error) {
	if platform != "linux" && platform != "darwin" || role != "worker" && role != "queue" {
		return Layout{}, errors.New("unsupported service platform or role")
	}
	if root == "" {
		root = filepath.Join(home, ".local", "share", "mycelium")
	}
	if !validArtifactPath(home) || !validArtifactPath(root) || nas != "" && !filepath.IsAbs(nas) {
		return Layout{}, errors.New("installation roots must be absolute")
	}
	dir := filepath.Join(root, role)
	state := filepath.Join(dir, "state")
	paths := Layout{
		Binary: filepath.Join(dir, "myce"), Config: filepath.Join(dir, "config.json"),
		Credentials: filepath.Join(dir, "credentials.json"), State: state,
		Database: filepath.Join(state, "myce.db"), Uploads: filepath.Join(state, "uploads"),
		ModelCache: filepath.Join(state, "model-cache"), EnvironmentCache: filepath.Join(state, "environment-cache"),
	}
	if platform == "linux" {
		paths.Unit = filepath.Join(home, ".config", "systemd", "user", "myce-"+role+".service")
	} else {
		paths.Unit = filepath.Join(home, "Library", "LaunchAgents", "local.mycelium."+role+".plist")
	}
	if nas != "" {
		data := filepath.Join(nas, "mycelium")
		paths.Checkpoints, paths.Models = filepath.Join(data, "checkpoints"), filepath.Join(data, "models")
		paths.Environments = filepath.Join(data, "environments")
	}
	return paths, nil
}
