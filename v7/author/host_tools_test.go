package author

import (
	"slices"
	"strings"
	"testing"

	"mycelium/v7/contract"
)

func TestPortableHostTools(t *testing.T) {
	dir, _ := checkout(t, map[string]string{
		"shell.sh":    "#!/bin/bash\nset -euo pipefail\nxcodebuild -version\nprintf 'done\\n'\n",
		"nested.sh":   "#!/bin/bash\n./shell.sh\n",
		"no-set.sh":   "#!/bin/sh\nxcodebuild -version > version.txt\ntest -s version.txt\n",
		"exit.sh":     "#!/bin/sh\nexit 0\nxcodebuild -version\n",
		"portable.sh": "#!/bin/bash\nif [ \"$(uname)\" = Darwin ]; then xcodebuild -version; else echo ok; fi\n",
		"fallback.sh": "#!/bin/bash\nxcodebuild -version || echo ok\n",
		"comment.sh":  "#!/bin/bash\n# xcodebuild -version\necho 'xcodebuild -version'\n",
		"python.py":   "import subprocess\nsubprocess.run([\n    'xcodebuild', '-version',\n], check=True)\n",
		"early.py":    "import subprocess\nimport sys\nsys.exit(0)\nsubprocess.run(['xcodebuild', '-version'], check=True)\n",
		"late.py":     "import subprocess\nimport sys\nsubprocess.run(['xcodebuild', '-version'], check=True)\nsys.exit(0)\n",
		"early.js":    "process.exit(0);\nrequire('child_process').execFileSync('xcodebuild', ['-version']);\n",
		"swift.py":    "import subprocess\nsubprocess.run(['swift', 'build'], check=True)\n",
		"Makefile":    ".PHONY: xcode portable\nxcode:\n\txcodebuild -version\nportable:\n\t@echo ok\n",
		"Package.swift": `import PackageDescription
let package = Package(name: "App", targets: [.executableTarget(name: "App")])
`,
		"Sources/App/main.swift": "import AppKit\nprint(NSApplication.self)\n",
		"cuda.sh":                "#!/bin/bash\nnvcc --version\n",
		"missing.sh":             "#!/bin/bash\nexample-no-such-tool\n",
		"install.sh":             "#!/bin/bash\nset -e\n./setup.sh\nexample-installed-tool check\n",
		"setup.sh":               "#!/bin/bash\n# Fixture representing an installer.\n",
	})
	t.Chdir(dir)
	for _, test := range []struct {
		command string
		need    []string
		exclude []string
		noHints bool
	}{
		{command: "./shell.sh", need: []string{"xcodebuild"}},
		{command: "./nested.sh", need: []string{"xcodebuild"}},
		{command: "./no-set.sh", need: []string{"xcodebuild"}},
		{command: "./exit.sh", exclude: []string{"xcodebuild"}},
		{command: "make xcode", need: []string{"xcodebuild"}},
		{command: "make portable", exclude: []string{"xcodebuild"}},
		{command: "python3 python.py", need: []string{"xcodebuild"}},
		{command: "python3 early.py", exclude: []string{"xcodebuild"}},
		{command: "python3 late.py", need: []string{"xcodebuild"}},
		{command: "node early.js", exclude: []string{"xcodebuild"}},
		{command: "python3 swift.py", need: []string{"swift", "xcrun"}},
		{command: "swift build", need: []string{"swift", "xcrun"}},
		{command: "./portable.sh", exclude: []string{"xcodebuild"}},
		{command: "./fallback.sh", exclude: []string{"xcodebuild"}},
		{command: "./comment.sh", exclude: []string{"xcodebuild", "echo"}},
		{command: "./cuda.sh", need: []string{"nvcc"}},
		{command: "./missing.sh", need: []string{"example-no-such-tool"}},
		{command: "./install.sh", need: []string{"example-installed-tool"}},
		{command: "./shell.sh --override", exclude: []string{"xcodebuild"}, noHints: true},
	} {
		t.Run(test.command, func(t *testing.T) {
			sub, release, err := Portable(t.Context(), PortableOptions{
				Command: strings.Fields(test.command), Resolve: true,
			}, contract.Overrides{NoToolHints: test.noHints})
			if err != nil {
				t.Fatal(err)
			}
			if release != nil {
				defer release()
			}
			for _, tool := range test.need {
				if !slices.Contains(sub.Spec.ToolHints, tool) && !slices.Contains(sub.Spec.Needs.Tools, tool) {
					t.Errorf("missing %s from requirements %v and hints %v", tool, sub.Spec.Needs.Tools, sub.Spec.ToolHints)
				}
				if tool != "swift" || test.command != "swift build" {
					if slices.Contains(sub.Spec.Needs.Tools, tool) {
						t.Errorf("guess %s became a hard requirement", tool)
					}
				}
			}
			for _, tool := range test.exclude {
				if slices.Contains(sub.Spec.Needs.Tools, tool) || slices.Contains(sub.Spec.ToolHints, tool) {
					t.Errorf("unexpected %s in requirements %v and hints %v", tool, sub.Spec.Needs.Tools, sub.Spec.ToolHints)
				}
			}
		})
	}
}

func TestPortableInlineXcodeBuildRequiresFullXcode(t *testing.T) {
	dir, _ := checkout(t, map[string]string{"setup.sh": "#!/bin/sh\n"})
	t.Chdir(dir)
	for _, test := range []struct {
		name, script string
		required     bool
	}{
		{"simulator test", "set -e -o pipefail\nxcodebuild test -project App.xcodeproj -destination \"platform=iOS Simulator,name=iPhone 17\"\ntar -czf app.tar.gz Build", true},
		{"tool installed by script", "bash setup.sh\nxcodebuild -version", false},
		{"custom Xcode", "DEVELOPER_DIR=/opt/Xcode xcodebuild -version", false},
		{"optional Xcode", "xcodebuild -version || true", false},
		{"nonfatal Xcode", "xcodebuild -version\necho continuing", false},
		{"direct Xcode", "xcodebuild -version", true},
	} {
		t.Run(test.name, func(t *testing.T) {
			sub, _, err := Portable(t.Context(), PortableOptions{
				Command: []string{"bash", "-c", test.script}, OS: "macos", Resolve: true,
			}, contract.Overrides{})
			if err != nil {
				t.Fatal(err)
			}
			if slices.Contains(sub.Spec.Needs.Tools, "xcodebuild") != test.required {
				t.Fatalf("xcodebuild required = %t, got requirements %v", test.required, sub.Spec.Needs.Tools)
			}
		})
	}
}

func TestFanOutDoesNotShareTheFirstPiecesToolHints(t *testing.T) {
	dir, _ := checkout(t, map[string]string{"Makefile": "apple:\n\txcodebuild -version\nportable:\n\t@echo portable\n"})
	t.Chdir(dir)
	sub, release, err := Portable(t.Context(), PortableOptions{
		Command: []string{"make", "{}"}, Trials: []string{"apple", "portable"}, Lock: "none", Resolve: true,
	}, contract.Overrides{})
	if err != nil {
		t.Fatal(err)
	}
	if release != nil {
		defer release()
	}
	if sub.Spec.FanOut == nil || len(sub.Spec.FanOut.Pieces) != 2 || len(sub.Spec.ToolHints) != 0 {
		t.Fatalf("expected two pieces without shared tool hints, got %+v, hints %v", sub.Spec.FanOut, sub.Spec.ToolHints)
	}
}

func TestHostToolsUsesSelectedNPMRecipeAndFrozenSource(t *testing.T) {
	dir, run := checkout(t, map[string]string{
		"package.json": `{"scripts":{"check":"./build.sh","other":"other-tool","precheck":"tsc && project-bin","types":"tsc"},"devDependencies":{"project-bin":"1.0.0","typescript":"1.0.0"}}`,
		"build.sh":     "#!/bin/bash\nrequired-tool --help\n",
	})
	tree := strings.TrimSpace(run("rev-parse", "HEAD^{tree}"))
	writeFiles(t, dir, map[string]string{"build.sh": "different-tool --help\n"})
	names, err := nameFiles(t.Context(), dir, tree, [][]string{{"npm", "run", "check"}}, nil, nil, nil, false, "", "", false)
	if err != nil {
		t.Fatal(err)
	}
	got, _ := names.hostTools(tree, []string{"npm", "run", "check"})
	if want := []string{"required-tool"}; !slices.Equal(got, want) {
		t.Fatalf("got %v, want %v", got, want)
	}
	got, _ = names.hostTools(tree, []string{"npm", "run", "types"})
	if !slices.Equal(got, []string{"tsc"}) {
		t.Fatalf("without a lock the alias must remain a hint: %v", got)
	}
	lock := contract.Environment{LockFile: "package-lock.json", Files: map[string][]byte{
		"package-lock.json": []byte(`{"packages":{"node_modules/typescript":{"bin":{"tsc":"bin/tsc"}}}}`),
	}}
	if !lockedTool(lock, "tsc", nil) {
		t.Fatal("the npm lock must cover the aliased binary")
	}
}
