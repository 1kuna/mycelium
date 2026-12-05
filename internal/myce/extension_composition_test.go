package myce

import (
	"testing"

	"gopkg.in/yaml.v3"
)

func freezeComposition(t testing.TB, e Extension) Extension {
	t.Helper()
	b, err := yaml.Marshal(e)
	if err != nil {
		t.Fatal(err)
	}
	e.Files["extension.yaml"] = b
	e, err = extensionFromFiles(e.Files)
	if err != nil {
		t.Fatal(err)
	}
	return e
}

func TestAdapterNPMLockWorkerCompatibility(t *testing.T) {
	target := ExecutionTarget{OS: "linux", Arch: "amd64", Platform: "cpu"}
	legacyTarget := ExecutionTarget{OS: "darwin", Arch: "arm64", Platform: "cpu"}
	bundle := freezeComposition(t, Extension{
		Name: "node-recipe", Version: "1", Purpose: "locked Node fixture",
		Variants: []ExtensionVariant{
			{Target: target, Execution: ExecutionSpec{Main: ExecutionMember{Command: []string{"node", "work.js"}, Environment: "app"}},
				Environments: map[string]EnvironmentRecipe{"app": {Backend: "npm", LockFile: "web/package-lock.json"}}},
			{Target: legacyTarget, Execution: ExecutionSpec{Main: ExecutionMember{Command: []string{"true"}}}},
		},
		Files: map[string][]byte{
			"web/package-lock.json": []byte(`{"lockfileVersion":3,"packages":{"":{}}}`),
			"web/package.json":      []byte(`{"name":"fixture"}`),
		},
	})
	r := bundle.Variants[0].Environments["app"]
	if r.Key == "" || r.Target == nil || *r.Target != target || len(r.Files) != 2 {
		t.Fatalf("npm recipe was not frozen: %+v", r)
	}

	q := &Queue{}
	for _, target := range []ExecutionTarget{target, legacyTarget} {
		worker := &Machine{GPU: target.Platform, CapabilityProfile: &CapabilityProfile{OS: target.OS, Arch: target.Arch}}
		if bundle.matchesTarget(worker) || q.extensionPreparationRecipe(bundle, worker).Key != "" {
			t.Fatalf("a previous worker would receive a bundle it cannot read on %v", target)
		}
		worker.Capabilities = []string{entryNPMLockCapability}
		if !bundle.matchesTarget(worker) || q.extensionPreparationRecipe(bundle, worker).Key == "" {
			t.Fatalf("a compatible worker could not prepare the bundle on %v", target)
		}
	}
}
