package author

import (
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"mycelium/v7/contract"
)

func TestPortableLockedNodeWorkspaceFromMember(t *testing.T) {
	for _, test := range []struct {
		backend, lock, data, config, settings string
	}{
		{"pnpm", "pnpm-lock.yaml", "lockfileVersion: '9.0'\nimporters: {.: {}, apps/app: {}}\n",
			"pnpm-workspace.yaml", "packages: ['apps/*']\n"},
		{"yarn", "yarn.lock", "__metadata: {version: 8, cacheKey: 10c0}\n",
			".yarnrc.yml", "nodeLinker: node-modules\n"},
	} {
		t.Run(test.backend, func(t *testing.T) {
			dir, _ := checkout(t, map[string]string{
				"package.json":              `{"private":true}`,
				"package-lock.json":         `{"lockfileVersion":3}`,
				"web/package.json":          `{"private":true,"workspaces":["apps/*"]}`,
				"web/" + test.lock:          test.data,
				"web/" + test.config:        test.settings,
				"web/pixi.toml":             "[workspace]\n",
				"web/pixi.lock":             "version: 6\nenvironments: {}\npackages: []\n",
				"web/apps/app/package.json": `{"name":"app","version":"1.0.0"}`,
			})
			t.Chdir(filepath.Join(dir, "web/apps/app"))
			const edited = `{"name":"app","version":"1.0.0","scripts":{"test":"node test.cjs"}}`
			writeFiles(t, ".", map[string]string{"package.json": edited, "test.cjs": "console.log('new source')"})
			for _, program := range []string{test.backend, "node"} {
				sub, release, err := Portable(t.Context(), PortableOptions{
					Command: []string{program, "test.cjs"}, Project: "fixture", Resolve: true,
				}, contract.Overrides{})
				if err != nil {
					t.Fatal(err)
				}
				if release != nil {
					release()
				}
				e := sub.Spec.Environment
				if e.Backend != test.backend || e.LockFile != "web/"+test.lock ||
					string(e.Files[test.config]) != test.settings || string(e.Files["apps/app/package.json"]) != edited ||
					e.Files["apps/app/test.cjs"] != nil || slices.Contains(sub.Spec.Needs.Tools, program) {
					t.Fatalf("wrong environment for %s: %+v", program, e)
				}
			}
			if test.backend == "yarn" {
				writeFiles(t, dir, map[string]string{"web/.yarnrc.yml": "nodeLinker: node-modules\nnpmAuthIdent: example:secret\n"})
				_, _, err := Portable(t.Context(), PortableOptions{
					Command: []string{"yarn", "test"}, Project: "fixture", Resolve: true,
				}, contract.Overrides{})
				if err == nil || !strings.Contains(err.Error(), "holds a password or token") || strings.Contains(err.Error(), "example:secret") {
					t.Fatalf("expected a credential refusal, got %v", err)
				}
			}
		})
	}
}
