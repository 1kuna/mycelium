package author

import (
	"os"
	"path/filepath"
	"testing"

	"mycelium/v7/contract"
	"mycelium/v7/env"
)

func TestNPMWorkspaceRecipeIdentity(t *testing.T) {
	root := t.TempDir()
	write := func(name, data string) {
		t.Helper()
		file := filepath.Join(root, name)
		if err := os.MkdirAll(filepath.Dir(file), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(file, []byte(data), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	const lock = `{"lockfileVersion":3,"packages":{"":{"workspaces":["packages/*"]},
		"node_modules/@fixture/app":{"resolved":"packages/app","link":true},"packages/app":{"version":"1.0.0"}}}`
	write("web/package.json", `{"private":true,"workspaces":["packages/*"]}`)
	write("web/package-lock.json", lock)
	write("web/packages/app/package.json", `{"name":"@fixture/app","version":"1.0.0"}`)
	write("web/packages/app/index.js", "module.exports = 1")

	freeze := func() (string, map[string][]byte) {
		t.Helper()
		e := contract.Environment{Backend: "npm", LockFile: "web/package-lock.json"}
		if err := attachLock(&e, root); err != nil {
			t.Fatal(err)
		}
		return env.RecipeKey(contract.EnvironmentRecipe{Backend: e.Backend, LockFile: e.LockFile, Files: e.Files}), e.Files
	}
	key, files := freeze()
	if len(files) != 3 || len(files["packages/app/package.json"]) == 0 {
		t.Fatalf("wanted the workspace manifest among the three recipe files, got %d files", len(files))
	}
	write("web/packages/app/index.js", "module.exports = 2")
	if got, _ := freeze(); got != key {
		t.Fatal("editing source invalidated the install")
	}
	write("web/packages/app/package.json", `{"name":"@fixture/app","version":"1.0.0","description":"edited"}`)
	changed, _ := freeze()
	if changed == key {
		t.Fatal("editing the workspace manifest did not invalidate the install")
	}
	write("web/package-lock.json", lock+"\n")
	if got, _ := freeze(); got == changed {
		t.Fatal("editing the lock did not invalidate the install")
	}
}
