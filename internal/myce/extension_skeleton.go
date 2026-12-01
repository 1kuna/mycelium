package myce

import (
	"fmt"
	"os"
	"path/filepath"

	"gopkg.in/yaml.v3"
)

type ExtensionSkeleton struct {
	Name, Version           string
	Target                  ExecutionTarget
	Command, Check, Outputs []string
}

// WriteExtensionSkeleton validates an authoring recipe before creating its folder.
func WriteExtensionSkeleton(folder string, recipe ExtensionSkeleton) error {
	// Authoring fields only; legacy wire fields never enter the skeleton.
	description := map[string]any{
		"name": recipe.Name, "version": recipe.Version,
		"purpose":       "Wrap an existing app; describe its prerequisites and result contract",
		"default_class": "batch", "outputs": recipe.Outputs,
		"variants": []any{map[string]any{
			"target":       recipe.Target,
			"environments": map[string]EnvironmentRecipe{"app": {Backend: "uv", Python: "3.11", LockFile: "requirements.txt"}},
			"needs":        map[string]float64{"memory_gb": 1, "host_memory_gb": 1},
			"execution":    ExecutionSpec{Main: ExecutionMember{Environment: "app", Command: recipe.Command}},
			"check":        recipe.Check,
		}},
	}
	b, err := yaml.Marshal(description)
	if err != nil {
		return err
	}
	// Validate in an owned temporary folder before reserving the destination.
	temporary, err := os.MkdirTemp(filepath.Dir(folder), ".extension-init-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(temporary)
	if err = os.WriteFile(filepath.Join(temporary, "extension.yaml"), b, 0600); err != nil {
		return err
	}
	if err = os.WriteFile(filepath.Join(temporary, "requirements.txt"), []byte("# Add the existing app's pinned dependencies. Empty for standard-library apps.\n"), 0600); err != nil {
		return err
	}
	if _, err = ReadExtension(temporary); err != nil {
		return fmt.Errorf("invalid skeleton: %w", err)
	}
	if err = os.Mkdir(folder, 0700); err != nil {
		return err
	}
	if err = os.Rename(filepath.Join(temporary, "extension.yaml"), filepath.Join(folder, "extension.yaml")); err != nil {
		return err
	}
	if err = os.Rename(filepath.Join(temporary, "requirements.txt"), filepath.Join(folder, "requirements.txt")); err != nil {
		return err
	}
	return nil
}
