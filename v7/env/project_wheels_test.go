package env

import (
	"strings"
	"testing"

	"mycelium/v7/contract"
)

func TestWheelImageIdentityFollowsArtifactScope(t *testing.T) {
	const lock = `lock-version = "1.0"
created-by = "uv"
[[packages]]
name = "fixture"
version = "1.0"
archive = {url = "https://myce.invalid/wheels/123/fixture-1.0-py3-none-any.whl", hashes = {sha256 = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"}}
`
	recipe := func(project, data string) *contract.EnvironmentRecipe {
		t.Helper()
		spec := contract.Spec{Project: project, Environment: contract.Environment{LockFile: "pylock.toml", Python: "3.12",
			Files: map[string][]byte{"pylock.toml": []byte(data)}}}
		vs, err := Variants(spec, nil)
		if err != nil {
			t.Fatal(err)
		}
		return vs[0].Environment
	}

	a, b := recipe("alpha", lock), recipe("beta", lock)
	if a.ImageKey == b.ImageKey || a.WheelProject != "alpha" || b.WheelProject != "beta" {
		t.Fatalf("private images must keep the supplying project's scope: alpha %s, beta %s", a.ImageKey, b.ImageKey)
	}
	public := strings.Replace(lock, "myce.invalid/wheels/123", "files.pythonhosted.org/packages", 1)
	a, b = recipe("alpha", public), recipe("beta", public)
	if a.ImageKey != b.ImageKey || a.WheelProject != "" || b.WheelProject != "" {
		t.Fatalf("public wheel image must be shared across projects: alpha %s, beta %s", a.ImageKey, b.ImageKey)
	}
}
