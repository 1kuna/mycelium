package worker

import (
	"encoding/json"
	"os"
	"path/filepath"
	"slices"

	"mycelium/v7/contract"
	"mycelium/v7/env"
	"mycelium/v7/runtime"
)

// NativeRuntimeConfig sets the same directory and credential boundaries for a
// worker and its local setup check.
func NativeRuntimeConfig(home string, n contract.NodeConfig, installed, disposable bool) runtime.Config {
	environments := filepath.Join(n.CacheRoot, "environments")
	hidden, credentials := HiddenPaths(home, n)
	credentials = append(credentials, env.PublicArchiveRoot(environments))
	return runtime.Config{StateRoot: n.StateRoot, Enclosing: enclosingJob(hidden), Installed: installed && !n.Personal, Disposable: disposable,
		Slice: n.Slice, Hide: hidden, Credentials: credentials, WorkerDir: filepath.Join(hidden[0], "worker"),
		PublicImages: env.PublicImageRoot(environments), PrivateWheelCache: env.ProjectWheelCache(environments), EnvironmentCache: environments, BuildDataRoot: n.CacheRoot,
		EnvironmentEntryParents: env.EnvironmentEntryParents(environments)}
}

// HiddenPaths lists what attempts never read: what every installed role keeps (its
// config, credentials, joining file and identity, a co-installed queue's
// database), the operator's fleet secrets, and every credential file
// an installed role names, wherever it lives: this worker's, a co-installed
// role's, and those an earlier install of either used (r6.77's fleet
// environment file, credentials, joining file, secret root and shared
// authority password). This worker's own state root stays theirs.
func HiddenPaths(home string, n contract.NodeConfig) (roots, credentials []string) {
	root := filepath.Join(home, ".local", "share", "mycelium")
	roots = []string{root, filepath.Join(home, ".config", "myce")}
	credentials = append([]string{n.Credentials, n.JoiningFile}, n.Hidden...)
	configs, _ := filepath.Glob(filepath.Join(root, "*", "config.json"))
	for _, path := range configs {
		var c struct { // v7's keys and r6.77's
			Credentials string   `json:"credentials"`
			JoiningFile string   `json:"joining_file"`
			Environment string   `json:"environment_file"`
			SecretRoot  string   `json:"secret_root"`
			SharedPass  string   `json:"shared_authority_password_file"`
			Hidden      []string `json:"hidden_credentials"`
		}
		if data, err := os.ReadFile(path); err == nil && json.Unmarshal(data, &c) == nil {
			credentials = append(append(credentials, c.Credentials, c.JoiningFile, c.Environment, c.SecretRoot, c.SharedPass), c.Hidden...)
		}
	}
	return roots, slices.Compact(slices.Sorted(slices.Values(slices.DeleteFunc(credentials, func(p string) bool { return p == "" }))))
}

// enclosingJob is the folder of the Mycelium job this process runs in, when a
// hidden root holds it: myce dev in a job, whose project and temporary files
// its own jobs use.
func enclosingJob(hidden []string) string {
	scratch := os.Getenv(contract.EnvScratch)
	if scratch == "" {
		return ""
	}
	job := filepath.Dir(scratch)
	for _, root := range hidden {
		if rel, err := filepath.Rel(root, job); err == nil && rel != "." && filepath.IsLocal(rel) {
			return job
		}
	}
	return ""
}
