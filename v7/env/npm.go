package env

import (
	"context"
	"encoding/json"
	"fmt"
	"io/fs"
	"maps"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strings"

	"github.com/pelletier/go-toml/v2"
	"gopkg.in/yaml.v3"

	"mycelium/v7/contract"
	"mycelium/v7/localfs"
)

// CopyNPMModules preserves npm's relative symlinks and executable files in
// an attempt-owned tree. Reserve space before falling back to a disk copy.
func CopyNPMModules(ctx context.Context, sweep contract.Sweeper, source, dest string) error {
	if err := os.MkdirAll(filepath.Dir(dest), 0o755); err != nil {
		return err
	}
	if clonePublicTree(ctx, source, dest) != "" {
		return nil
	}
	if err := localfs.RemoveTree(dest); err != nil && !os.IsNotExist(err) {
		return err
	}
	block, err := localfs.AllocationBlockSize(filepath.Dir(dest))
	if err != nil {
		return err
	}
	bytes, err := launchCopyBytes(ctx, source, block)
	if err != nil {
		return err
	}
	hold, err := sweep.Reserve(ctx, contract.DiskWrite{Path: dest, Bytes: bytes, NoEvict: true})
	if err != nil {
		return err
	}
	defer hold.Release()
	allocate := func(f *os.File, size int64) (bool, error) {
		return hold.Allocate(dest, uint64(size), func() (bool, error) {
			return localfs.Preallocate(f, size)
		})
	}
	return localfs.CopyDiskTree(ctx, dest, os.DirFS(source), nil, allocate)
}

type npmLockPackage struct {
	Link                 bool
	Optional             bool
	Resolved             string
	Dependencies         map[string]string
	PeerDependencies     map[string]string
	OptionalDependencies map[string]string
}

func npmWorkspacePackages(files map[string][]byte) (map[string]npmLockPackage, map[string]bool) {
	var manifest struct{ Workspaces json.RawMessage }
	if json.Unmarshal(files["package.json"], &manifest) != nil || len(manifest.Workspaces) == 0 {
		return nil, nil
	}
	var lock struct{ Packages map[string]npmLockPackage }
	if json.Unmarshal(files["package-lock.json"], &lock) != nil {
		return nil, nil
	}
	members := map[string]bool{}
	for _, entry := range lock.Packages {
		dir := entry.Resolved
		if _, exists := lock.Packages[dir]; entry.Link && exists && dir != "." &&
			fs.ValidPath(dir) && !strings.ContainsAny(dir, `\:`) &&
			!slices.Contains(strings.Split(dir, "/"), "node_modules") {
			members[dir] = true
		}
	}
	return lock.Packages, members
}

func npmMemberManifests(members map[string]bool) []string {
	manifests := make([]string, 0, len(members))
	for dir := range members {
		manifests = append(manifests, path.Join(dir, "package.json"))
	}
	slices.Sort(manifests)
	return manifests
}

// NPMMemberManifests takes the membership npm recorded in the lock. npm has
// already expanded the workspace patterns (including exclusions).
func NPMMemberManifests(files map[string][]byte) []string {
	_, members := npmWorkspacePackages(files)
	return npmMemberManifests(members)
}

// NPMWorkspaceLayout chooses whether installed packages need a common copy
// with the workspace links. Otherwise Node follows package links back to the
// prepared cache, where only the workspace manifests are present.
func NPMWorkspaceLayout(files map[string][]byte) (manifests []string, copyModules bool) {
	packages, members := npmWorkspacePackages(files)
	manifests = npmMemberManifests(members)
	if len(manifests) == 0 {
		return manifests, false
	}
	names := map[string]bool{}
	for location, entry := range packages {
		if !entry.Link || !members[entry.Resolved] {
			continue
		}
		const separator = "/node_modules/"
		location = "/" + location
		if at := strings.LastIndex(location, separator); at >= 0 {
			names[location[at+len(separator):]] = true
		}
	}
	for location, entry := range packages {
		if location == "" || members[location] {
			continue
		}
		for _, group := range []map[string]string{entry.Dependencies, entry.PeerDependencies, entry.OptionalDependencies} {
			for name := range group {
				if names[name] && npmResolvesToMember(packages, members, location, name) {
					return manifests, true
				}
			}
		}
	}
	return manifests, false
}

func npmResolvesToMember(packages map[string]npmLockPackage, members map[string]bool, location, name string) bool {
	for dir := location; ; dir = path.Dir(dir) {
		if path.Base(dir) != "node_modules" {
			if entry, ok := packages[path.Join(dir, "node_modules", name)]; ok {
				// npm can skip an optional package during installation.
				return entry.Optional || entry.Link && members[entry.Resolved]
			}
		}
		if dir == "." || dir == "/" {
			return true // the lock does not establish a different target
		}
	}
}

// nodeLockFindings uses only frozen recipe inputs. Differences here hold on
// every worker, so they are job faults even before a package manager runs.
func nodeLockFindings(r contract.EnvironmentRecipe) []error {
	var findings []error
	lockName := path.Base(r.LockFile)
	add := func(message string) {
		findings = append(findings, invalid("job_environment_invalid", message))
	}
	_, pixiLock := r.Files["pixi.lock"]
	_, pixiManifest := r.Files["pixi.toml"]
	if pixiLock || pixiManifest {
		var workspace map[string]any
		switch b := r.Files["pixi.toml"]; {
		case len(b) == 0:
			add(fmt.Sprintf("the %s Node layer needs a nonempty pixi.toml beside %s", r.Backend, lockName))
		case toml.Unmarshal(b, &workspace) != nil:
			add("pixi.toml must be valid TOML")
		}
		if b := r.Files["pixi.lock"]; len(b) == 0 {
			add(fmt.Sprintf("the %s Node layer needs a nonempty pixi.lock beside %s", r.Backend, lockName))
		} else if finding := pixiLockFinding(b); finding != "" {
			add(finding + " Regenerate it with pixi lock.")
		}
	}

	var manifest map[string]json.RawMessage
	if b := r.Files["package.json"]; len(b) > 0 && (json.Unmarshal(b, &manifest) != nil || manifest == nil) {
		add("package.json must be a valid JSON object")
	}

	var lock struct {
		Version  int                                   `json:"lockfileVersion"`
		Packages map[string]map[string]json.RawMessage `json:"packages"`
	}
	if b := r.Files["package-lock.json"]; len(b) > 0 {
		switch {
		case json.Unmarshal(b, &lock) != nil:
			add("package-lock.json must be valid npm lock JSON")
		case lock.Version < 1:
			add(fmt.Sprintf("package-lock.json has unsupported lockfileVersion %d. Regenerate it with npm install.", lock.Version))
		case lock.Version > 3:
			findings = append(findings, invalid(contract.BuildDiagnosticLockVersion,
				fmt.Sprintf("package-lock.json has lockfileVersion %d. Mycelium supports npm lockfile versions up to 3.", lock.Version)))
		}
		for _, entry := range lock.Packages {
			if entry == nil {
				add("package-lock.json packages entries must be objects. Regenerate it with npm install.")
				break
			}
		}
	}
	// npm may omit the root package or normalize declarations there. Only
	// npm ci has enough information to check that it can install the lock.
	return findings
}

func pixiLockFinding(b []byte) string {
	var lock map[string]yaml.Node
	if yaml.Unmarshal(b, &lock) != nil || lock == nil {
		return "pixi.lock must be a valid YAML mapping."
	}
	var version uint64
	tag := lock["version"]
	if tag.ShortTag() != "!!int" || tag.Decode(&version) != nil || version == 0 {
		return "pixi.lock must declare a positive integer version."
	}
	// Rattler lock versions 4 through 7 require these two top-level fields.
	// Older and future versions can use a different shape.
	if version >= 4 && version <= 7 &&
		(lock["environments"].Kind != yaml.MappingNode || lock["packages"].Kind != yaml.SequenceNode) {
		return "pixi.lock must contain an environments mapping and a packages list."
	}
	return ""
}

var pixiNodeTargets = map[string]contract.ExecutionTarget{
	"linux-64":      {OS: "linux", Arch: "amd64"},
	"linux-aarch64": {OS: "linux", Arch: "arm64"},
	"osx-64":        {OS: "darwin", Arch: "amd64"},
	"osx-arm64":     {OS: "darwin", Arch: "arm64"},
	"win-64":        {OS: "windows", Arch: "amd64"},
	"win-arm64":     {OS: "windows", Arch: "arm64"},
}

// nodeLayerTargets uses the default environment's declared platforms.
// A V7 Pixi lock can use platform names distinct from conda subdirectories.
func nodeLayerTargets(r contract.EnvironmentRecipe) []contract.ExecutionTarget {
	if !r.LockedNode() || len(r.Files["pixi.lock"]) == 0 {
		return nil
	}
	var lock struct {
		Platforms    []struct{ Name, Subdir string }
		Environments map[string]struct {
			Packages map[string]yaml.Node
		}
	}
	if yaml.Unmarshal(r.Files["pixi.lock"], &lock) != nil {
		return nil
	}
	packages := lock.Environments["default"].Packages
	if len(packages) == 0 {
		return nil
	}
	subdirs := make(map[string]string, len(lock.Platforms))
	for _, p := range lock.Platforms {
		if p.Subdir != "" {
			subdirs[p.Name] = p.Subdir
		}
	}
	targets := make([]contract.ExecutionTarget, 0, len(packages))
	for _, name := range slices.Sorted(maps.Keys(packages)) {
		if subdir := subdirs[name]; subdir != "" {
			name = subdir
		}
		if target, ok := pixiNodeTargets[name]; ok && !slices.Contains(targets, target) {
			targets = append(targets, target)
		}
	}
	return targets
}
