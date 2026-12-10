package env

import (
	"encoding/json"
	"fmt"
	"io/fs"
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
	if b := r.Files["package.json"]; len(b) > 0 && (json.Unmarshal(b, &manifest) != nil || manifest == nil) {
		findings = append(findings, "package.json must be a valid JSON object")
	}

	var lock struct {
		Version  int                        `json:"lockfileVersion"`
		Packages map[string]json.RawMessage `json:"packages"`
	}
	if b := r.Files["package-lock.json"]; len(b) > 0 {
		switch {
		case json.Unmarshal(b, &lock) != nil:
			findings = append(findings, "package-lock.json must be valid npm lock JSON")
		case lock.Version < 1 || lock.Version > 3:
			findings = append(findings, fmt.Sprintf("package-lock.json has unsupported lockfileVersion %d. Regenerate it with npm install.", lock.Version))
		}
	}
	// npm may omit the root package or normalize declarations there. Only
	// npm ci has enough information to check that it can install the lock.
	return findings
}
