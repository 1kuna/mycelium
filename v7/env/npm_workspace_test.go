package env

import (
	"encoding/json"
	"testing"
)

func TestNPMWorkspaceLayout(t *testing.T) {
	for _, test := range []struct {
		name, group, override string
		ambiguous             bool
		copy                  bool
	}{
		{name: "workspace alone"},
		{name: "dependency", group: "dependencies", copy: true},
		{name: "peer", group: "peerDependencies", copy: true},
		{name: "optional", group: "optionalDependencies", copy: true},
		{name: "nested registry package", group: "dependencies", override: "{}"},
		{name: "possibly absent nested package", group: "dependencies", override: `{"optional":true}`, copy: true},
		{name: "ambiguous workspace resolution", group: "dependencies", ambiguous: true, copy: true},
		{name: "nested workspace link", group: "peerDependencies", override: `{"link":true,"resolved":"apps/lib"}`, copy: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			packages := map[string]json.RawMessage{
				"apps/lib":                  json.RawMessage(`{}`),
				"node_modules/@example/lib": json.RawMessage(`{"link":true,"resolved":"apps/lib"}`),
				"node_modules/consumer":     json.RawMessage(`{}`),
			}
			if test.group != "" {
				packages["node_modules/consumer"] = json.RawMessage(`{"` + test.group + `":{"@example/lib":"*"}}`)
			}
			if test.ambiguous {
				packages["node_modules/other/node_modules/@example/lib"] = packages["node_modules/@example/lib"]
				delete(packages, "node_modules/@example/lib")
			}
			if test.override != "" {
				packages["node_modules/consumer/node_modules/@example/lib"] = json.RawMessage(test.override)
			}
			lock, err := json.Marshal(map[string]any{"packages": packages})
			if err != nil {
				t.Fatal(err)
			}
			members, copyModules := NPMWorkspaceLayout(map[string][]byte{
				"package.json":      []byte(`{"workspaces":["apps/*"]}`),
				"package-lock.json": lock,
			})
			if len(members) != 1 || members[0] != "apps/lib/package.json" || copyModules != test.copy {
				t.Fatalf("layout = %v, copy = %t, want apps/lib/package.json, copy = %t", members, copyModules, test.copy)
			}
		})
	}
}
