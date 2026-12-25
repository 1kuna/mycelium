package env

import (
	"path"
	"regexp"
	"slices"
	"strings"

	"gopkg.in/yaml.v3"

	"mycelium/v7/contract"
)

// ToolPackages names the conda-forge package for a tool a project may call.
// Workers aren't expected to have these. A shell, Git, make and a C compiler
// come with the machine. Plain "go" can't build C code, which the race detector
// needs, so Go is the package that can.
var ToolPackages = map[string]string{
	"uv": "uv", "uvx": "uv", "node": "nodejs", "npm": "nodejs", "npx": "nodejs", "pnpm": "pnpm", "yarn": "yarn",
	"bun": "bun", "deno": "deno", "go": "go-cgo", "cargo": "rust", "rustc": "rust", "java": "openjdk", "ruby": "ruby",
	"ffmpeg": "ffmpeg", "ffprobe": "ffmpeg", "magick": "imagemagick", "sqlite3": "sqlite", "jq": "jq", "rg": "ripgrep",
	"pdfinfo": "poppler", "pdftotext": "poppler", "pdftoppm": "poppler", "nginx": "nginx",
	"cmake": "cmake", "ninja": "ninja", "just": "just", "python": "python", "python3": "python",
}

// PixiTools is what a pixi.lock installs in its default environment, by the
// kind of machine: package names to versions.
type PixiTools map[contract.ExecutionTarget]map[string]string

var (
	condaPackage = regexp.MustCompile(`^(.+)-([^-]+)-[^-]+\.(?:conda|tar\.bz2)$`)
	pythonMinor  = regexp.MustCompile(`^python(3\.[0-9]+)$`)
)

// PixiLockTools is nil for a lock it can't read.
func PixiLockTools(lock []byte) PixiTools {
	var l struct {
		Platforms    []struct{ Name, Subdir string }
		Environments map[string]struct {
			Packages map[string][]struct{ Conda, Pypi string }
		}
	}
	if yaml.Unmarshal(lock, &l) != nil {
		return nil
	}
	var out PixiTools
	for platform, packages := range l.Environments["default"].Packages {
		for _, p := range l.Platforms {
			if p.Name == platform && p.Subdir != "" {
				platform = p.Subdir
			}
		}
		target, ok := pixiNodeTargets[platform]
		if !ok {
			continue
		}
		names := map[string]string{}
		for _, p := range packages {
			if m := condaPackage.FindStringSubmatch(path.Base(p.Conda)); m != nil {
				names[m[1]] = m[2]
			}
			// These wheels hold the program itself.
			if name, _, _ := strings.Cut(path.Base(p.Pypi), "-"); slices.Contains([]string{"uv", "cmake", "ninja"}, name) {
				names[name] = ""
			}
		}
		if out == nil {
			out = PixiTools{}
		}
		out[target] = names
	}
	return out
}

// Supplies reports that every kind of machine in the lock that target covers
// gets the tool from it.
func (p PixiTools) Supplies(target contract.ExecutionTarget, tool string) bool {
	pkg, version := ToolPackages[tool], ""
	if m := pythonMinor.FindStringSubmatch(tool); m != nil {
		pkg, version = "python", m[1]+"."
	}
	found := false
	for on, names := range p {
		if target.OS != "" && target.OS != on.OS || target.Arch != "" && target.Arch != on.Arch {
			continue
		}
		has, ok := names[pkg]
		if !ok {
			has, ok = names[strings.TrimSuffix(pkg, "-cgo")]
		}
		if !ok && version == "" {
			_, ok = names[tool]
		}
		if !ok || !strings.HasPrefix(has+".", version) {
			return false
		}
		found = true
	}
	return found
}

// dropSuppliedTools takes the tools the job's own environment installs off the
// list the machine must have.
func dropSuppliedTools(v *contract.Variant, r contract.EnvironmentRecipe) {
	if len(v.Tools) == 0 {
		return
	}
	if lock := r.Files["pixi.lock"]; len(lock) > 0 {
		tools := PixiLockTools(lock)
		v.Tools = slices.DeleteFunc(slices.Clone(v.Tools), func(tool string) bool { return tools.Supplies(v.Target, tool) })
	}
}
