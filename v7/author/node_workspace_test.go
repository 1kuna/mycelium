package author

import (
	"bytes"
	"fmt"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"

	"mycelium/v7/contract"
)

func TestPlainCommandNodeLockFallbacks(t *testing.T) {
	dir, _ := checkout(t, map[string]string{
		"package.json":      `{"private":true}`,
		"yarn.lock":         "__metadata: {version: 8}\n",
		".yarnrc.yml":       "nodeLinker: pnp\n",
		"pnpm-lock.yaml":    "lockfileVersion: '9.0'\n",
		"package-lock.json": `{"lockfileVersion":3}`,
	})
	for _, test := range []struct{ program, lock string }{
		{"node", "package-lock.json"},
		{"bash", "package-lock.json"},
		{"pnpm", "pnpm-lock.yaml"},
	} {
		lock, _, err := commandLock(t.Context(), dir, "HEAD", ".", test.program)
		if err != nil || lock != test.lock {
			t.Fatalf("%s: lock = %q, error = %v", test.program, lock, err)
		}
	}
	pnp, _ := checkout(t, map[string]string{
		"package.json": `{"packageManager":"yarn@4.19.0"}`,
		"yarn.lock":    "__metadata: {version: 8}\n",
		".yarnrc.yml":  "nodeLinker: pnp\n",
	})
	if lock, _, err := commandLock(t.Context(), pnp, "HEAD", ".", "node"); err != nil || lock != "yarn.lock" {
		t.Fatalf("PnP project should discover its lock before checking its linker: lock = %q, error = %v", lock, err)
	}
	python, _ := checkout(t, map[string]string{
		"uv.lock":        "version = 1\n",
		"yarn.lock":      "# yarn lockfile v1\n",
		"pnpm-lock.yaml": "lockfileVersion: '9.0'\n",
	})
	if lock, _, err := commandLock(t.Context(), python, "HEAD", ".", "bash"); err != nil || lock != "uv.lock" {
		t.Fatalf("shell command in a uv project: lock = %q, error = %v", lock, err)
	}
}

func TestNodeInstallersCanBeSuppliedWithoutPreparingTheirLocks(t *testing.T) {
	for _, manager := range []string{"pnpm", "yarn"} {
		if !onlyLaunched(map[string]bool{manager: true})[manager] {
			t.Fatalf("--lock none dropped the requested installer %s", manager)
		}
	}
}

func TestLockedNodeDefersOversizedEntryMetadata(t *testing.T) {
	dir, _ := checkout(t, map[string]string{
		"package.json":      `{"private":true}`,
		"package-lock.json": `{"lockfileVersion":3,"packages":{}}`,
		"pixi.toml":         "[workspace]\n",
		"pixi.lock":         "version: 6\nenvironments: {}\npackages: []\n",
		"app/package.json":  `{"main":"main.js","description":"` + strings.Repeat("a", maxDocument) + `"}`,
		"app/main.js":       "console.log('ok')",
	})
	t.Chdir(dir)
	discovery := &Discovery{}
	sub, _, err := Portable(t.Context(), PortableOptions{
		Command: []string{"node", "./app"}, Project: "fixture", Resolve: true, Discovery: discovery,
	}, contract.Overrides{})
	if err != nil {
		t.Fatal(err)
	}
	if !discovery.Inferred.Partial || sub.Spec.Environment.LockFile != "package-lock.json" {
		t.Fatal("expected partial script discovery and the frozen lock")
	}
}

func TestYarnClassicTokenIsDetected(t *testing.T) {
	if !secretSetting([]byte(`"//registry.example.invalid/:_authToken" "fixture-token"`), ".yarnrc") {
		t.Fatal("a literal token in a classic Yarn setting was accepted")
	}
	if secretSetting([]byte(`"//registry.example.invalid/:_authToken" "${YARN_TOKEN}"`), ".yarnrc") {
		t.Fatal("a variable reference in a classic Yarn setting was rejected")
	}
}

func TestYarnReleaseFitsFrozenSource(t *testing.T) {
	const examples = `"Must be in valid uri format like dotenv://:key_1234@dotenv.org/vault/.env.vault?environment=development"; "ssh://"+user+"@"+host;`
	data := examples + strings.Repeat("/", 3<<20)
	dir, _ := checkout(t, map[string]string{
		"package.json":            `{"private":true}`,
		"yarn.lock":               "__metadata: {version: 8}\n",
		".yarnrc.yml":             "nodeLinker: node-modules\nyarnPath: .yarn/releases/test.cjs\n",
		".yarn/releases/test.cjs": data,
		"pixi.toml":               "[workspace]\n",
		"pixi.lock":               "version: 6\nenvironments: {}\npackages: []\n",
	})
	t.Chdir(dir)
	sub, release, err := Portable(t.Context(), PortableOptions{
		Command: []string{"yarn", "test"}, Project: "fixture",
	}, contract.Overrides{})
	if err != nil {
		t.Fatal(err)
	}
	if release != nil {
		defer release()
	}
	if got := sub.Spec.Environment.Files[".yarn/releases/test.cjs"]; string(got) != data {
		t.Fatalf("froze %d bytes of a %d-byte release", len(got), len(data))
	}
	if !frozenEnvironmentCredential("yarn", ".yarn/releases/test.cjs", []byte(`const registry = "https://fixture-user:fixture-token@registry.example.invalid";`)) {
		t.Fatal("a literal credential in a Yarn release file was accepted")
	}
}

func TestFrozenNodeRefusesLocalFileDependency(t *testing.T) {
	dir, _ := checkout(t, map[string]string{
		"package.json":   `{"dependencies":{"local":"file:../outside"}}`,
		"pnpm-lock.yaml": "lockfileVersion: '9.0'\n",
	})
	err := attachNodeWorkspace(t.Context(), &environment{Backend: "pnpm", LockFile: "pnpm-lock.yaml"}, dir, "HEAD")
	if err == nil || !strings.Contains(err.Error(), "file: dependency") {
		t.Fatalf("expected a local dependency refusal, got %v", err)
	}
}

func TestPortableLockedNodeWorkspaceFromMember(t *testing.T) {
	for _, test := range []struct {
		backend, lock, data, config, settings string
	}{
		{"pnpm", "pnpm-lock.yaml", "lockfileVersion: '9.0'\nimporters: {.: {}, apps/app: {}}\n",
			"pnpm-workspace.yaml", "packages: ['apps/*']\n"},
		{"yarn", "yarn.lock", "__metadata: {version: 8, cacheKey: 10c0}\n'app@workspace:apps/app': {resolution: 'app@workspace:apps/app'}\n",
			".yarnrc.yml", "nodeLinker: node-modules\n"},
		{"yarn", "yarn.lock", "# yarn lockfile v1\n", ".yarnrc", "--ignore-scripts false\n"},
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
				"web/fixtures/package.json": "fixture outside workspace patterns",
				"web/.gitattributes":        "fixtures export-ignore\n",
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
					e.Files["apps/app/test.cjs"] != nil || e.Files["fixtures/package.json"] != nil ||
					slices.Contains(sub.Spec.Needs.Tools, program) {
					t.Fatalf("wrong environment for %s: %+v", program, e)
				}
			}
			if test.config == ".yarnrc.yml" {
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

func TestNodeSettingsWithoutSecrets(t *testing.T) {
	for name, body := range map[string]string{
		"pnpm-workspace.yaml": "catalog:\n  jsonwebtoken: ^9.0.2\n",
		".yarnrc.yml":         "npmAuthToken: \"${NPM_TOKEN-}\"\n",
		"nested/.yarnrc.yml":  "npmAuthToken: \"${NPM_TOKEN:-}\"\n",
		".npmrc":              "//registry.example.invalid/:_authToken = ${NPM_TOKEN}\n",
	} {
		t.Run(name, func(t *testing.T) {
			dir, _ := checkout(t, map[string]string{name: body, "run.sh": "true\n"})
			t.Chdir(dir)
			if _, _, err := Portable(t.Context(), PortableOptions{Command: []string{"bash", "run.sh"}, Resolve: true}, contract.Overrides{}); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestNodeEnvironmentAllowsUsernameOnlyURLs(t *testing.T) {
	for _, name := range []string{"package.json", ".yarn/releases/test.cjs"} {
		if frozenEnvironmentCredential("yarn", name, []byte(`"ssh://git@github.com/sample/example"`)) {
			t.Errorf("%s: a username alone is not a credential", name)
		}
		for _, text := range []string{
			`"https://user:password@registry.example.invalid"`,
			`"https://fixture-token@github.com/sample/example"`,
			`"ssh://git:fixture-token@registry.example.invalid"`,
			`"dotenv://:fixture-token@registry.example.invalid/vault"`,
			`"git+ssh://git@github.com/sample/example?token=fixture-token"`,
		} {
			if !frozenEnvironmentCredential("yarn", name, []byte(text)) {
				t.Errorf("%s: URL credential went undetected", name)
			}
		}
	}
	for _, file := range []string{"pixi.toml", "pixi.lock"} {
		if !frozenEnvironmentCredential("yarn", file, []byte(`"ssh://git@github.com/sample/example"`)) {
			t.Errorf("%s: a preexisting frozen file was exempted from its credential check", file)
		}
	}
}

func TestAutomaticNodeLockUsesPreviousBehaviorWhenUnavailable(t *testing.T) {
	for _, tc := range []struct{ name, lock, manifest string }{
		{"oversized", "lockfileVersion: '9.0'\n#" + strings.Repeat("a", 2<<20), `{"private":true}`},
		{"file dependency", "lockfileVersion: '9.0'\n", `{"dependencies":{"fixture":"file:../fixture"}}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir, _ := checkout(t, map[string]string{
				"package.json": tc.manifest, "pnpm-lock.yaml": tc.lock, "run.js": "console.log('ok')",
				"pixi.toml": "[workspace]\n", "pixi.lock": "version: 6\nenvironments: {}\npackages: []\n",
			})
			t.Chdir(dir)
			d := &Discovery{}
			for _, command := range [][]string{{"node", "run.js"}, {"pnpm", "test"}} {
				sub, release, err := Portable(t.Context(), PortableOptions{Command: command, Discovery: d, Resolve: true}, contract.Overrides{})
				if release != nil {
					defer release()
				}
				if err != nil || sub.Spec.Environment.Backend == "pnpm" || !slices.ContainsFunc(d.Notes, func(note string) bool {
					return strings.Contains(note, "pnpm packages were not installed")
				}) {
					t.Fatalf("%v: recipe %s, notes %v, error %v", command, sub.Spec.Environment.Backend, d.Notes, err)
				}
			}
			opts := PortableOptions{Lock: "pnpm-lock.yaml", Command: []string{"pnpm", "test"}, Resolve: true}
			if _, _, err := Portable(t.Context(), opts, contract.Overrides{}); err == nil {
				t.Fatalf("expected explicit lock refusal for %v", opts.Command)
			}
		})
	}
}

func TestAutomaticYarnPnPUsesPreviousBehavior(t *testing.T) {
	dir, _ := checkout(t, map[string]string{
		"package.json":            `{"packageManager":"yarn@4.5.3","scripts":{"test":"node check.cjs"}}`,
		"yarn.lock":               "__metadata: {version: 8}\n",
		".yarnrc.yml":             "yarnPath: .yarn/releases/yarn.cjs\n",
		".yarn/releases/yarn.cjs": "console.log('fixture')",
		"pixi.toml":               "[workspace]\n",
		"pixi.lock":               "version: 6\nenvironments: {}\npackages: []\n",
	})
	t.Chdir(dir)
	opts := PortableOptions{Command: []string{"yarn", "test"}, Resolve: true}
	sub, _, err := Portable(t.Context(), opts, contract.Overrides{})
	if err != nil || sub.Spec.Environment.Backend == "yarn" {
		t.Fatalf("PnP command did not use the previous path: backend %q, %v", sub.Spec.Environment.Backend, err)
	}
	opts.Lock = "yarn.lock"
	if _, _, err := Portable(t.Context(), opts, contract.Overrides{}); err == nil {
		t.Fatal("an explicit PnP lock should still be refused")
	}
}

func TestPortableKeepsSettingsAndArgumentCredentialsLocal(t *testing.T) {
	for _, test := range []struct{ file, key string }{
		{"auth.json", "OPENAI_API_KEY"}, {"auth.json", "client_secret"}, {"auth.json", "id_token"}, {"auth.json", "accessToken"},
		{".npmrc", "npm_token"}, {".docker/config.json", "identitytoken"},
		{".kube/config", "id-token"}, {".kube/config", "refresh-token"}, {".kube/config", "client-secret"},
	} {
		t.Run(test.file+"/"+test.key, func(t *testing.T) {
			body := fmt.Sprintf("%s=fixture-value\n", test.key)
			if strings.HasSuffix(test.file, ".json") {
				body = fmt.Sprintf(`{%q:"fixture-value"}`, test.key)
			}
			dir, _ := checkout(t, map[string]string{test.file: body, "run.sh": "true\n"})
			t.Chdir(dir)
			opts := PortableOptions{Command: []string{"bash", "run.sh"}, Resolve: true}
			if _, _, err := Portable(t.Context(), opts, contract.Overrides{}); err == nil || !strings.Contains(err.Error(), "holds a password or token") {
				t.Fatalf("expected a refusal for %s: %v", test.file, err)
			}
		})
	}
	for _, arg := range []string{"https://fixture-token@github.com/fixture/project", "postgres://user:pass@registry.example.invalid/fixture"} {
		if err := checkCredentialArgs([]string{"echo", arg}); err == nil {
			t.Error("expected a refusal for a credential in a command URL")
		}
	}
}

// Use the original scanners as an oracle for file types and command arguments
// that were already checked before the pnpm and Yarn support.
func TestNodeSupportPreservesExistingCredentialScans(t *testing.T) {
	legacySetting := regexp.MustCompile(`(?i)(?:_auth|"auth"|"key"|"access"|"refresh"|auth_?token|token|passw(?:or)?d|secret|api[-_]?key|key-data|private_?key)["']?[ \t]*[=:][ \t]*["']?([^\s"',}]+)|\bpassword[ \t]+([^\s=:]+)|://[^/\s:@]*:([^/\s@]+)@`)
	legacyNonSecret := regexp.MustCompile(`^(\$\{?\w+\??\}?|[{\[].*|true|false|null)$`)
	legacyArgument := regexp.MustCompile(`(?i)(^|[[:space:]])--?(password|token|api[-_]key|access[-_]token|secret)(=|[[:space:]]|$)|://[^/[:space:]]+@|[?&](signature|token|key|x-amz-signature)=|authorization:\s*(bearer|basic)\s`)
	settings := []string{".npmrc", ".pypirc", ".netrc", "auth.json", ".kube/config", ".docker/config.json"}
	keys := []string{
		"auth", "_auth", "key", "access", "refresh", "auth_token", "accessToken", "id-token",
		"refresh-token", "identitytoken", "npm_token", "npmAuthToken", "token", "password",
		"passwd", "secret", "client_secret", "client-secret", "api-key", "OPENAI_API_KEY",
		"id_token", "client-key-data", "privateKey", "setuptools", "catalog",
	}
	values := []string{"fixture-value", "${FIXTURE_TOKEN}", "${FIXTURE_TOKEN-}", "${FIXTURE_TOKEN:-}", "true", "https://fixture:password@registry.example.invalid"}
	shapes := []string{"%s=%s", "%s = '%s'", "%s: %s", "{%q:%q}", "%s %s"}
	checked := 0
	for _, name := range settings {
		for _, key := range keys {
			for _, value := range values {
				for _, shape := range shapes {
					data := fmt.Appendf(nil, shape, key, value)
					want := false
					for _, match := range legacySetting.FindAllSubmatch(data, -1) {
						want = want || !legacyNonSecret.Match(bytes.Join(match[1:], nil))
					}
					if got := secretSetting(data, name); got != want {
						t.Errorf("%s %q: expected main result %v", name, data, want)
					}
					checked++
				}
			}
		}
	}
	args := []string{"--token=x", "arg --password x", "authorization: Bearer fixture", "?key=fixture", "?signature=fixture", "https://registry.example.invalid", "git@host:path", "arg=value"}
	for _, scheme := range []string{"http", "https", "ssh", "git+ssh", "postgres", "mongodb+srv", "dotenv", "ftp"} {
		for _, authority := range []string{"user", "user:pass", ":token", "token", "git"} {
			args = append(args, scheme+"://"+authority+"@registry.example.invalid/path")
		}
	}
	for _, arg := range args {
		if got, want := checkCredentialArgs([]string{"echo", arg}) != nil, legacyArgument.MatchString(arg); got != want {
			t.Errorf("%q: expected main result %v", arg, want)
		}
	}
	t.Logf("matched main on %d settings and %d command arguments", checked, len(args))
}
