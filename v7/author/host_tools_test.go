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
		"portable.sh": "#!/bin/bash\nif [ \"$(uname)\" = Darwin ]; then xcodebuild -version; else echo ok; fi\n",
		"fallback.sh": "#!/bin/bash\nxcodebuild -version || echo ok\n",
		"comment.sh":  "#!/bin/bash\n# xcodebuild -version\necho 'xcodebuild -version'\n",
		"python.py":   "import subprocess\nsubprocess.run([\n    'xcodebuild', '-version',\n], check=True)\n",
		"swift.py":    "import subprocess\nsubprocess.run(['swift', 'build'], check=True)\n",
		"Makefile":    ".PHONY: xcode portable\nxcode:\n\txcodebuild -version\nportable:\n\t@echo ok\n",
		"Package.swift": `import PackageDescription
let package = Package(name: "App", targets: [.executableTarget(name: "App")])
`,
		"Sources/App/main.swift": "import AppKit\nprint(NSApplication.self)\n",
		"cuda.sh":                "#!/bin/bash\nnvcc --version\n",
		"missing.sh":             "#!/bin/bash\nexample-no-such-tool\n",
	})
	t.Chdir(dir)
	for _, test := range []struct {
		command string
		need    []string
		exclude []string
	}{
		{command: "./shell.sh", need: []string{"xcodebuild"}},
		{command: "./nested.sh", need: []string{"xcodebuild"}},
		{command: "make xcode", need: []string{"xcodebuild"}},
		{command: "make portable", exclude: []string{"xcodebuild"}},
		{command: "python3 python.py", need: []string{"xcodebuild"}},
		{command: "python3 swift.py", need: []string{"swift", "xcrun"}},
		{command: "swift build", need: []string{"swift", "xcrun"}},
		{command: "./portable.sh", exclude: []string{"xcodebuild"}},
		{command: "./fallback.sh", exclude: []string{"xcodebuild"}},
		{command: "./comment.sh", exclude: []string{"xcodebuild", "echo"}},
		{command: "./cuda.sh", need: []string{"nvcc"}},
		{command: "./missing.sh", need: []string{"example-no-such-tool"}},
	} {
		t.Run(test.command, func(t *testing.T) {
			sub, release, err := Portable(t.Context(), PortableOptions{
				Command: strings.Fields(test.command), Resolve: true,
			}, contract.Overrides{})
			if err != nil {
				t.Fatal(err)
			}
			if release != nil {
				defer release()
			}
			for _, tool := range test.need {
				if !slices.Contains(sub.Spec.Needs.Tools, tool) {
					t.Errorf("missing %s from %v", tool, sub.Spec.Needs.Tools)
				}
			}
			for _, tool := range test.exclude {
				if slices.Contains(sub.Spec.Needs.Tools, tool) {
					t.Errorf("unexpected %s in %v", tool, sub.Spec.Needs.Tools)
				}
			}
		})
	}
}

func TestHostToolsUsesSelectedNPMRecipeAndFrozenSource(t *testing.T) {
	dir, run := checkout(t, map[string]string{
		"package.json": `{"scripts":{"check":"./build.sh","other":"other-tool","precheck":"project-bin"},"devDependencies":{"project-bin":"1.0.0"}}`,
		"build.sh":     "#!/bin/bash\nrequired-tool --help\n",
	})
	tree := strings.TrimSpace(run("rev-parse", "HEAD^{tree}"))
	writeFiles(t, dir, map[string]string{"build.sh": "different-tool --help\n"})
	names, err := nameFiles(t.Context(), dir, tree, [][]string{{"npm", "run", "check"}}, nil, nil, nil, false, "", "", false)
	if err != nil {
		t.Fatal(err)
	}
	if got, want := names.hostTools(tree, []string{"npm", "run", "check"}), []string{"required-tool"}; !slices.Equal(got, want) {
		t.Fatalf("got %v, want %v", got, want)
	}
}
