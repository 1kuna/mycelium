package env

import (
	"encoding/json"
	"fmt"
	"io/fs"
	"maps"
	"strings"

	"mycelium/v7/contract"
)

// npmLockFindings uses only frozen recipe inputs. Differences here hold on
// every worker, so they are job faults even before a package manager runs.
func npmLockFindings(r contract.EnvironmentRecipe) []string {
	var findings []string
	if !fs.ValidPath(r.LockFile) || strings.ContainsAny(r.LockFile, `\:`) {
		findings = append(findings, "npm lock_file must be a work-tree-relative path to package-lock.json")
	}
	_, pixiLock := r.Files["pixi.lock"]
	_, pixiManifest := r.Files["pixi.toml"]
	if pixiLock || pixiManifest {
		for _, name := range []string{"pixi.lock", "pixi.toml"} {
			if len(r.Files[name]) == 0 {
				findings = append(findings, "the npm Node layer needs a nonempty "+name+" beside package-lock.json")
			}
		}
	}

	var manifest map[string]json.RawMessage
	var lock struct {
		Version  int                        `json:"lockfileVersion"`
		Packages map[string]json.RawMessage `json:"packages"`
	}
	if b := r.Files["package.json"]; len(b) > 0 && (json.Unmarshal(b, &manifest) != nil || manifest == nil) {
		findings = append(findings, "package.json must be a valid JSON object")
	}
	if b := r.Files["package-lock.json"]; len(b) > 0 && json.Unmarshal(b, &lock) != nil {
		return append(findings, "package-lock.json must be valid npm lock JSON")
	}
	switch {
	case len(r.Files["package-lock.json"]) == 0:
		return findings // the shared lock check already found it missing
	case lock.Version < 1 || lock.Version > 3:
		return append(findings, fmt.Sprintf("package-lock.json has unsupported lockfileVersion %d; regenerate it with npm install", lock.Version))
	case lock.Version == 1:
		return findings // npm checks the legacy format during npm ci
	}
	var root map[string]json.RawMessage
	if json.Unmarshal(lock.Packages[""], &root) != nil || root == nil {
		return append(findings, `package-lock.json needs its root packages[""] entry; regenerate it with npm install`)
	}
	for _, field := range []string{"dependencies", "devDependencies", "optionalDependencies", "peerDependencies"} {
		var want, got map[string]string
		if b := manifest[field]; b != nil && json.Unmarshal(b, &want) != nil {
			findings = append(findings, "package.json "+field+" must map package names to version strings")
		} else if b := root[field]; b != nil && json.Unmarshal(b, &got) != nil {
			findings = append(findings, "package-lock.json root "+field+" must map package names to version strings")
		} else if manifest != nil && !maps.Equal(want, got) {
			findings = append(findings, "package.json "+field+" differs from package-lock.json; run npm install and commit both files")
		}
	}
	return findings
}
