package env

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strings"

	"mycelium/v7/contract"
	"mycelium/v7/procenv"
)

func hash(v any) string {
	b, _ := json.Marshal(v)
	h := sha256.Sum256(b)
	return hex.EncodeToString(h[:])
}

// RecipeKey is an environment's content identity: equal keys build equal
// environments on one machine. Where the lock was read from is not
// identity; its bytes are.
func RecipeKey(r contract.EnvironmentRecipe) string {
	key := hash(struct {
		Backend, Environment, Python, Lock, Binary string
		Build                                      []string
		Files                                      map[string][]byte
		Assets                                     contract.FileManifest
	}{r.Backend, r.Environment, r.Python, path.Base(r.LockFile), path.Base(r.Binary), r.Build, r.Files, r.Assets})
	if r.PublicDirectWheels {
		return hash("public-direct-wheels-v2:" + key)
	}
	if r.PublicPackages {
		// Older cache entries could include environments built from source.
		return hash("public-packages-v2:" + key)
	}
	return key
}

// withExtensionFiles fills an extension recipe's files from its bundle: the
// lock and companions it names, plus the whole bundle under extension/ when
// a build step or binary refers to it.
func withExtensionFiles(r contract.EnvironmentRecipe, x *contract.Extension) contract.EnvironmentRecipe {
	r.PublicPackages, r.PublicDirectWheels = false, false
	if len(r.Files) > 0 {
		return r
	}
	r.Files = map[string][]byte{}
	if r.LockFile != "" {
		dir := path.Dir(r.LockFile)
		names, _ := lockFiles(r.Backend, r.LockFile)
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

func lockFiles(backend, lock string) ([]string, error) {
	name := path.Base(lock)
	switch {
	case backend == "pixi" && name == "pixi.lock":
		return []string{"pixi.lock", "pixi.toml"}, nil
	case backend == "npm" && name == "package-lock.json":
		return []string{"package-lock.json", "package.json"}, nil
	case (backend == "" || backend == "uv") && name == "requirements.txt":
		return []string{"requirements.txt"}, nil
	case (backend == "" || backend == "uv") && (name == "uv.lock" || name == "pyproject.toml"):
		return []string{"uv.lock", "pyproject.toml"}, nil
	}
	return nil, fmt.Errorf("unsupported lock %s for backend %q", lock, backend)
}

// plan lists the install commands for a recipe and its activation, as
// paths relative to the environment folder. Every install reads only the
// exact lock: uv sync --frozen, pixi install --frozen, npm ci.
func plan(r contract.EnvironmentRecipe, dir, root string) ([][]string, map[string]string, error) {
	var steps [][]string
	act := map[string]string{}
	switch {
	case r.LockFile == "" && r.Binary == "" && len(r.Build) == 0:
		return nil, nil, errors.New("recipe requires either a lock file or a binary/build")
	case r.LockFile == "":
	case r.Backend == "pixi":
		name := r.Environment
		if name == "" {
			name = "default"
		}
		steps = append(steps, []string{"pixi", "install", "--frozen", "--environment", name})
		act["PATH"], act["CONDA_PREFIX"] = filepath.Join(".pixi", "envs", name, "bin"), filepath.Join(".pixi", "envs", name)
	case r.Backend == "npm":
		if r.Files["pixi.lock"] != nil {
			steps = append(steps, []string{"pixi", "install", "--frozen"})
		}
		steps = append(steps, []string{"npm", "ci", "--cache", filepath.Join(root, "downloads", "npm"), "--prefer-offline", "--no-audit", "--no-fund"})
		act["PATH"], act["NODE_PATH"] = filepath.Join("node_modules", ".bin"), "node_modules"
	case r.Backend == "" || r.Backend == "uv":
		if r.Python == "" {
			return nil, nil, errors.New("a Python lock file requires a python version")
		}
		if r.Files["uv.lock"] != nil {
			steps = append(steps, []string{"uv", "sync", "--frozen", "--no-dev", "--no-install-project", "--no-editable", "--python", r.Python})
		} else {
			steps = append(steps, []string{"uv", "venv", "--python", r.Python, filepath.Join(dir, "venv")},
				[]string{"uv", "pip", "sync", "--python", filepath.Join(dir, "venv", "bin", "python"), "requirements.txt"})
		}
		if r.UsesPublicPackages() {
			for i := range steps {
				steps[i] = append(steps[i], "--no-config")
			}
			last := len(steps) - 1
			steps[last] = append(steps[last], "--no-build")
			if r.Files["requirements.txt"] != nil {
				steps[last] = append(steps[last], "--require-hashes")
			}
		}
		act["PATH"], act["VIRTUAL_ENV"] = filepath.Join("venv", "bin"), "venv"
	default:
		return nil, nil, fmt.Errorf("unsupported environment backend %q", r.Backend)
	}
	if r.Binary != "" || len(r.Build) > 0 {
		if act["PATH"] == "" {
			act["PATH"] = "bin"
		}
	}
	if len(r.Build) > 0 {
		argv := slices.Clone(r.Build)
		rep := strings.NewReplacer("{root}", dir, "{extension}", filepath.Join(dir, "extension"))
		for i := range argv {
			argv[i] = rep.Replace(argv[i])
		}
		steps = append(steps, argv)
	}
	return steps, act, nil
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
		"UV_CACHE_DIR": filepath.Join(downloads, "uv"), "UV_PYTHON_INSTALL_DIR": filepath.Join(root, "python"),
		"UV_PROJECT_ENVIRONMENT": filepath.Join(dir, "venv"), "UV_LINK_MODE": "copy",
		"PIXI_CACHE_DIR": filepath.Join(downloads, "pixi"), "PIXI_NO_PROGRESS": "true", "npm_config_update_notifier": "false",
	})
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
// between variants (MY-12).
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
