package env

import (
	"testing"

	"mycelium/v7/contract"
)

func TestPythonLocksRefuseJobPaths(t *testing.T) {
	for _, tc := range []struct {
		name, contents string
	}{
		{"requirements.txt", "fixture @ file:///job/source\n"},
		{"requirements.txt", "-r../job/requirements.txt\n"},
		{"requirements.txt", "../job/archive.tar.gz\n"},
		{"requirements.txt", "fixture @ git+file:///job/repo@main\n"},
		{"uv.lock", "[[package]]\nsource = { directory = '../job/project' }\n"},
		{"uv.lock", "[[package]]\nsource = { url = 'file:///job/wheel.whl' }\n"},
	} {
		r := contract.EnvironmentRecipe{LockFile: tc.name, Python: "3.12",
			Files: map[string][]byte{tc.name: []byte(tc.contents), "pyproject.toml": []byte("[project]\n")}}
		if len(LockFindings(r)) == 0 {
			t.Errorf("local source accepted: %q", tc.contents)
		}
	}
}

func TestIsolatedImageKeyUsesProjectAndFrozenRecipe(t *testing.T) {
	r := contract.EnvironmentRecipe{LockFile: "requirements.txt", Python: "3.12",
		Files: map[string][]byte{"requirements.txt": []byte("example==1\n")}}
	key := isolatedImageKey(r, "project-a")
	if key == "" || key == RecipeKey(r) || key == isolatedImageKey(r, "project-b") {
		t.Fatal("isolated key must be distinct from the legacy key and from another project's key")
	}
	r.Files["requirements.txt"] = []byte("example==2\n")
	if key == isolatedImageKey(r, "project-a") {
		t.Fatal("changing a lock must change its image digest")
	}
}
