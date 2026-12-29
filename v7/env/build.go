package env

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"path"
	"path/filepath"
	"runtime"
	"slices"
	"strings"

	"mycelium/v7/anygpu"
	"mycelium/v7/contract"
	"mycelium/v7/localfs"
	"mycelium/v7/procenv"
)

func hash(v any) string {
	b, _ := json.Marshal(v)
	h := sha256.Sum256(b)
	return hex.EncodeToString(h[:])
}

const npmCachePrefix = "npm-v1-"
const requirementsCachePrefix = "requirements-v1-"

// RecipeKey is an environment's content identity: equal keys build equal
// environments on one machine. Where the lock was read from is not
// identity; its bytes are.
func RecipeKey(r contract.EnvironmentRecipe) string {
	return requirementsKey(r, baseRecipeKey(r))
}

func requirementsKey(r contract.EnvironmentRecipe, key string) string {
	if resolveRequirements(r) && !strings.HasPrefix(key, requirementsCachePrefix) {
		return requirementsCachePrefix + key
	}
	return key
}

func baseRecipeKey(r contract.EnvironmentRecipe) string {
	var bundledPath string
	if ambiguousBundledBinary(r) {
		bundledPath = r.Binary
	}
	return recipeKey(r, bundledPath)
}

func resolveRequirements(r contract.EnvironmentRecipe) bool {
	if r.Retarget || path.Base(r.LockFile) != "requirements.txt" || (r.Backend != "" && r.Backend != "uv") {
		return false
	}
	for line := range requirementLines(string(r.Files["requirements.txt"])) {
		if strings.Contains(line, "--hash") || strings.Contains(line, "--require-hashes") || strings.Contains(line, "#sha256=") {
			return false
		}
	}
	return true
}

func installRequirements(ctx context.Context, run func(...string) error, flags ...string) error {
	err := run(append([]string{"pip", "install", "-r", "requirements.txt"}, flags...)...)
	if err == nil || ctx.Err() != nil || ResolverReason(err) == "" {
		return err
	}
	// A list that conflicts with package metadata can still be synced as written.
	return run(append([]string{"pip", "sync", "requirements.txt"}, flags...)...)
}

func recipeKey(r contract.EnvironmentRecipe, bundledPath string) string {
	key := hash(struct {
		Backend, Environment, Python, Lock, Binary string
		Build                                      []string
		Files                                      map[string][]byte
		Assets                                     contract.FileManifest
		BundledPath                                string `json:",omitempty"`
	}{r.Backend, r.Environment, r.Python, path.Base(r.LockFile), path.Base(r.Binary), r.Build, r.Files, r.Assets, bundledPath})
	if r.LockedNPM() {
		// Rebuild legacy npm trees with the correct Node toolchain and
		// read-only publication before linking to them from staged source.
		return npmCachePrefix + key
	}
	if r.PublicPackages {
		// A verified reuse key must never activate an earlier source build.
		return hash("public-packages-v2:" + key)
	}
	if r.Retarget {
		return hash(anygpu.Rebuild + ":" + r.Platform + ":" + key)
	}
	return key
}

func ambiguousBundledBinary(r contract.EnvironmentRecipe) bool {
	selected := "extension/" + r.Binary
	if _, bundled := r.Files[selected]; !bundled {
		return false
	}
	base := path.Base(r.Binary)
	for name := range r.Files {
		if name != selected && strings.HasPrefix(name, "extension/") && path.Base(name) == base {
			return true
		}
	}
	return false
}

// BindExtensionRecipes restores the selected recipes from the single
// bundle in a staged launch. Keep the pin's compact header immutable.
func BindExtensionRecipes(v contract.Variant, x *contract.Extension) contract.Variant {
	if v.Environment != nil {
		r := withExtensionFiles(*v.Environment, x)
		v.Environment = &r
	}
	v.SidecarEnvironments = slices.Clone(v.SidecarEnvironments)
	for i, recipe := range v.SidecarEnvironments {
		v.SidecarEnvironments[i] = withExtensionFiles(recipe, x)
	}
	return v
}

// withExtensionFiles fills an extension recipe's files from its bundle: the
// lock and companions it names, plus the whole bundle under extension/ when
// a build step or binary refers to it.
func withExtensionFiles(r contract.EnvironmentRecipe, x *contract.Extension) contract.EnvironmentRecipe {
	r.PublicPackages = false
	if len(r.Files) > 0 {
		return r
	}
	r.Files = map[string][]byte{}
	if r.LockFile != "" {
		dir := path.Dir(r.LockFile)
		names, _ := LockFiles(r.Backend, r.LockFile)
		if r.Backend == "npm" {
			names = append(names, "pixi.lock", "pixi.toml")
		}
		for _, n := range names {
			if b, ok := x.Files[path.Join(dir, n)]; ok {
				r.Files[n] = b
			}
		}
	}
	if len(r.Build) > 0 || r.Binary != "" {
		for n, b := range x.Files {
			r.Files["extension/"+n] = b
		}
	}
	return r
}

// LockFiles lists the companion files to freeze alongside a recipe lock.
func LockFiles(backend, lock string) ([]string, error) {
	name := path.Base(lock)
	switch {
	case backend == "pixi" && name == "pixi.lock":
		return []string{"pixi.lock", "pixi.toml"}, nil
	case backend == "npm" && name == "package-lock.json":
		return []string{"package-lock.json", "package.json"}, nil
	case (backend == "" || backend == "uv") && name == wheelPlanFile:
		return []string{wheelPlanFile}, nil
	case (backend == "" || backend == "uv") && name == "requirements.txt":
		return []string{"requirements.txt"}, nil
	case (backend == "" || backend == "uv") && (name == "uv.lock" || name == "pyproject.toml"):
		return []string{"uv.lock", "pyproject.toml"}, nil
	}
	return nil, fmt.Errorf("unsupported lock %s for backend %q", lock, backend)
}

type buildStep struct {
	argv     []string
	activate map[string]string // paths this step makes available to later steps and jobs
	python   string            // the interpreter this step installs requirements.txt for
	pixi     string            // the Pixi environment this step installs; Pixi reports its activation
}

// plan gives each frozen install step the activation it produces.
// Paths are relative to the environment directory.
func plan(r contract.EnvironmentRecipe, dir, root string) ([]buildStep, error) {
	var steps []buildStep
	add := func(act map[string]string, argv ...string) {
		steps = append(steps, buildStep{argv: argv, activate: act})
	}
	addPixi := func(name string, argv ...string) {
		steps = append(steps, buildStep{argv: argv, pixi: name})
	}
	switch {
	case r.LockFile == "":
	case r.Backend == "pixi":
		name := r.Environment
		if name == "" {
			name = "default"
		}
		addPixi(name, "pixi", "install", "--frozen", "--environment", name)
	case r.Backend == "npm":
		if len(r.Files["pixi.lock"]) > 0 {
			addPixi("default", "pixi", "install", "--frozen")
		}
		add(map[string]string{"PATH": filepath.Join("node_modules", ".bin"), "NODE_PATH": "node_modules"},
			"npm", "ci", "--cache", filepath.Join(root, "downloads", "npm"), "--prefer-offline", "--no-audit", "--no-fund")
	case r.Backend == "" || r.Backend == "uv":
		if r.Python == "" {
			return nil, errors.New("a Python lock file requires a python version")
		}
		bin := "bin"
		python := "python"
		if runtime.GOOS == "windows" {
			bin, python = "Scripts", "python.exe"
		}
		venv := map[string]string{"PATH": filepath.Join("venv", bin), "VIRTUAL_ENV": "venv"}
		if r.Files["uv.lock"] != nil {
			add(venv, "uv", "sync", "--frozen", "--no-dev", "--no-install-project", "--no-editable", "--python", r.Python)
		} else {
			add(venv, "uv", "venv", "--python", r.Python, filepath.Join(dir, "venv"))
			target := filepath.Join(dir, "venv", bin, python)
			add(nil, "uv", "pip", "sync", "--python", target, "requirements.txt")
			steps[len(steps)-1].python = target
		}
		if r.PublicPackages {
			for i := range steps {
				steps[i].argv = append(steps[i].argv, "--no-config")
			}
			install := &steps[len(steps)-1].argv
			*install = append(*install, "--no-build")
			if r.Files["uv.lock"] == nil {
				*install = append(*install, "--require-hashes")
			}
		}
	default:
		return nil, fmt.Errorf("unsupported environment backend %q", r.Backend)
	}
	if len(r.Build) > 0 {
		argv := slices.Clone(r.Build)
		rep := strings.NewReplacer("{root}", dir, "{extension}", filepath.Join(dir, "extension"))
		for i := range argv {
			argv[i] = rep.Replace(argv[i])
		}
		add(nil, argv...)
	}
	return steps, nil
}

// pixiActivation is what Pixi gives a command in an installed environment:
// its own variables, [activation] entries and whatever the packages'
// activation scripts set, such as a toolchain that lives outside bin/.
// The result is stored relative to dir: new PATH entries as an activation
// layer and the other changed variables with {root} for dir.
func (c *Cache) pixiActivation(ctx context.Context, pixi, name, dir string, environ map[string]string, req contract.EnvRequest) (map[string]string, map[string]string, error) {
	output := installerOutput{limit: 1 << 20}
	argv := []string{pixi, "shell-hook", "--frozen", "--json", "--environment", name}
	if _, err := c.exec(ctx, argv, dir, environ, nil, nil, true, req, req.BackgroundRAM, &output, filepath.Join(dir, stepFile), nil, "", contract.OverlayMain); err != nil {
		return nil, nil, installerFailure(filepath.Base(dir), err, output, installerLock{}, nil)
	}
	var hook struct {
		Variables map[string]string `json:"environment_variables"`
	}
	lines := strings.Split(string(output.tail), "\n")
	for i := len(lines) - 1; i >= 0 && hook.Variables == nil; i-- {
		if err := json.Unmarshal([]byte(lines[i]), &hook); err != nil {
			hook.Variables = nil
		}
	}
	if hook.Variables == nil {
		return nil, nil, fmt.Errorf("pixi shell-hook printed no activation: %.1024s", output.tail)
	}
	roots := []string{dir}
	if real, err := filepath.EvalSymlinks(dir); err == nil && real != dir {
		roots = append(roots, real) // Pixi may report the resolved path
	}
	slices.SortFunc(roots, func(a, b string) int { return len(b) - len(a) }) // a link's target can contain it
	relative := func(v string) string {
		for _, root := range roots {
			v = strings.ReplaceAll(v, root, rootPlaceholder)
		}
		return v
	}
	var path []string
	vars := map[string]string{}
	for k, v := range hook.Variables {
		if !strings.EqualFold(k, "PATH") {
			if environ[k] != v {
				vars[k] = relative(v)
			}
			continue
		}
		before := filepath.SplitList(environ["PATH"])
		for _, entry := range filepath.SplitList(v) {
			if slices.Contains(before, entry) || slices.Contains(path, entry) {
				continue
			}
			for _, root := range roots {
				if rel, err := filepath.Rel(root, entry); err == nil && filepath.IsLocal(rel) {
					entry = rel
					break
				}
			}
			path = append(path, entry)
		}
	}
	return map[string]string{"PATH": joinPath(path...)}, vars, nil
}

// rootPlaceholder stands for the environment dir in recorded variables, so
// the record stays true when the environment is viewed from another path.
const rootPlaceholder = "{root}"

func joinPath(paths ...string) string {
	return strings.Join(slices.DeleteFunc(paths, func(p string) bool { return p == "" }), string(os.PathListSeparator))
}

// activate keeps the build layers in installation order. Package
// executables are available without shadowing the toolchain that built them.
func activate(active, layer map[string]string) {
	path := joinPath(active["PATH"], layer["PATH"])
	maps.Copy(active, layer)
	if path != "" {
		active["PATH"] = path
	}
}

func absoluteActivation(dir string, active map[string]string) map[string]string {
	out := make(map[string]string, len(active))
	for name, value := range active {
		if name == "PATH" {
			bins := filepath.SplitList(value)
			for i, bin := range bins {
				if !filepath.IsAbs(bin) {
					bins[i] = filepath.Join(dir, bin)
				}
			}
			out[name] = joinPath(bins...)
		} else {
			out[name] = filepath.Join(dir, value)
		}
	}
	return out
}

// installBinary places a recipe's binary in bin/, from the extension bundle
// or an absolute path, verifying its recorded SHA-256 when one was frozen.
func installBinary(r contract.EnvironmentRecipe, dir string) error {
	var b []byte
	var err error
	if bundled, ok := r.Files["extension/"+r.Binary]; ok {
		b = bundled
	} else if filepath.IsAbs(r.Binary) {
		if b, err = os.ReadFile(r.Binary); err != nil {
			return err
		}
	} else {
		return fmt.Errorf("binary %s is neither bundled nor an absolute path", r.Binary)
	}
	if want := string(r.Files["binary.sha256"]); want != "" {
		if got := sha256.Sum256(b); hex.EncodeToString(got[:]) != want {
			return errors.New("binary changed since submission")
		}
	}
	if err = os.MkdirAll(filepath.Join(dir, "bin"), 0700); err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(dir, "bin", path.Base(r.Binary)), b, 0700)
}

// buildEnv is the whole environment of a build (an environment's and an
// extension's setup): the worker's allow-list every work process starts
// from (procenv.Base, never its token), with caches under the cache root.
func buildEnv(root, dir string) map[string]string {
	downloads := filepath.Join(root, "downloads")
	return procenv.Base(os.Environ(), map[string]string{
		"HOME": dir, "TMPDIR": filepath.Join(dir, ".tmp"), "LANG": "C.UTF-8",
		"UV_CACHE_DIR": filepath.Join(downloads, "uv"), "UV_PYTHON_INSTALL_DIR": filepath.Join(root, pythonDir),
		"UV_PROJECT_ENVIRONMENT": filepath.Join(dir, "venv"), "UV_LINK_MODE": "copy",
		"PIXI_CACHE_DIR": filepath.Join(downloads, "pixi"), "PIXI_NO_PROGRESS": "true", "npm_config_update_notifier": "false",
	})
}

// uv and Pixi keep a source package's build directory in their shared cache.
// setuptools reuses any file there that looks newer than its source, so a
// build killed mid-copy leaves a truncated file that the next one packages.
// build_py, build_ext and build_scripts inherit force from [build]. The other
// commands default to off and must be named.
const forceSourceBuilds = `[build]
force=1
[build_clib]
force=1
[install_lib]
force=1
[install_data]
force=1
[install_scripts]
force=1
[install_headers]
force=1
`

// writeBuildConfig gives an installer's setuptools builds that setting
// through home, which must be a directory the worker made for the installer.
// It never replaces or follows an existing entry: a build may own that file.
func writeBuildConfig(home string) error {
	name := ".pydistutils.cfg"
	if runtime.GOOS == "windows" {
		name = "pydistutils.cfg"
	}
	config := filepath.Join(home, name)
	if _, err := os.Lstat(config); !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if err := os.MkdirAll(home, 0700); err != nil {
		return err
	}
	return localfs.PublishTemp(config, name+".tmp-", func(f *os.File) error {
		_, err := f.WriteString(forceSourceBuilds)
		// The installer can run under a separate job account.
		return errors.Join(err, f.Chmod(0644))
	}, os.Rename)
}

// expand replaces the literal argv placeholders: {extension}, {cache},
// {env.NAME.root} and {env.NAME.python}. Never shell text.
func expand(argv []string, extension, cache string, envs map[string]contract.Activation) []string {
	pairs := []string{"{extension}", extension, "{cache}", cache}
	for name, a := range envs {
		if name == "" {
			continue
		}
		pairs = append(pairs, "{env."+name+".root}", a.Dir, "{env."+name+".python}", python(a.Dir))
	}
	r := strings.NewReplacer(pairs...)
	out := slices.Clone(argv)
	for i := range out {
		out[i] = r.Replace(out[i])
	}
	return out
}

func python(dir string) string {
	if p := filepath.Join(dir, "venv", "bin", "python"); exists(p) {
		return p
	}
	matches, _ := filepath.Glob(filepath.Join(dir, ".pixi", "envs", "*", "bin", "python"))
	if len(matches) > 0 {
		return matches[0]
	}
	return filepath.Join(dir, "venv", "bin", "python")
}

func exists(p string) bool { _, err := os.Stat(p); return err == nil }

// variantFor is the extension variant for an exact target; no fallback
// between variants.
func variantFor(x *contract.Extension, t contract.ExecutionTarget) (contract.ExtensionVariant, bool) {
	for _, v := range x.Variants {
		if v.Target == t {
			return v, true
		}
	}
	if len(x.Variants) == 0 && slices.Contains(x.Platforms, t.Platform) {
		return contract.ExtensionVariant{Target: t, Check: x.Check, Baselines: x.Baselines}, true
	}
	return contract.ExtensionVariant{}, false
}

// writtenFor is the one variant a form for another GPU is made from.
func writtenFor(x *contract.Extension, platform string) (contract.ExtensionVariant, bool) {
	var found []contract.ExtensionVariant
	for _, v := range x.Variants {
		if v.Target.Platform == platform {
			found = append(found, v)
		}
	}
	if len(found) != 1 {
		return contract.ExtensionVariant{}, false
	}
	return found[0], true
}

// requestVariant is what the extension's author wrote for this request: the
// exact target's variant, or the one its form was rebuilt from.
func requestVariant(r contract.EnvRequest) (contract.ExtensionVariant, bool) {
	if r.Form != nil && r.Form.From != "" {
		return writtenFor(r.Extension, r.Form.From)
	}
	return variantFor(r.Extension, r.Target)
}

// RestoreExtensionFiles reattaches the bundle stored once per registration.
func RestoreExtensionFiles(x *contract.Extension) {
	for _, variant := range x.Variants {
		for name, recipe := range variant.Environments {
			variant.Environments[name] = withExtensionFiles(recipe, x)
		}
	}
}
