package authoring

import (
	"io"
	"os"
	"path"
	"path/filepath"
	"strings"

	"mycelium/internal/jobfiles"
	"mycelium/internal/myce"
)

func BundleNativeMetadata(recipe *myce.Extension, source jobfiles.Source, root string) bool {
	// Working-tree files are evidence only for a declared directory source.
	// Git path selection and snapshot contents need their own archive reader;
	// until then, never substitute unrelated working-tree bytes.
	if source.Directory == "" {
		recipe.Files = nil
		return false
	}
	directory := source.Directory
	if !filepath.IsAbs(directory) {
		directory = filepath.Join(root, directory)
	}
	files, err := os.OpenRoot(directory)
	if err != nil {
		recipe.Files = map[string][]byte{}
		return true // A declared directory was selected, even if metadata is missing.
	}
	defer files.Close()
	// Bundle only known lock/manifest and explicit build input files.
	// Payloads are never executed by an advice read. A 1 MiB metadata budget matches
	// the existing extension-description contract and bounds API transfer.
	budget := int64(1 << 20)
	recipe.Files = map[string][]byte{}
	for _, v := range recipe.Variants {
		for _, r := range v.Environments {
			dir := path.Dir(r.LockFile)
			_, names, _ := myce.EnvironmentLockInputs(r.Backend, r.LockFile)
			if r.Backend == "npm" {
				names = append(names, "pixi.lock", "pixi.toml")
			}
			var inputs []string
			for _, name := range names {
				inputs = append(inputs, path.Join(dir, name))
			}
			for _, arg := range r.Build {
				if file, ok := strings.CutPrefix(arg, "{extension}/"); ok {
					inputs = append(inputs, file)
				}
			}
			for _, file := range inputs {
				if !jobfiles.PortablePath(file) || strings.Contains(file, "\\") || recipe.Files[file] != nil {
					continue
				}
				input, err := jobfiles.OpenRegular(files, filepath.FromSlash(file))
				if err != nil {
					continue
				}
				info, err := input.Stat()
				if err != nil || info.Size() > budget {
					input.Close()
					continue
				}
				b, err := io.ReadAll(io.LimitReader(input, budget+1))
				input.Close()
				if err != nil || int64(len(b)) > budget {
					continue
				}
				budget -= int64(len(b))
				recipe.Files[file] = b
			}
		}
	}
	return true
}
