package env

import (
	"os"
	"path/filepath"
	"testing"
)

// Every Mac has /usr/bin/xcodebuild. Only one with a full Xcode can run it,
// also while the Command Line Tools stay the machine's choice.
func TestXcodeLauncherNeedsXcode(t *testing.T) {
	t.Setenv("PATH", "/usr/bin")
	root, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	commandLine, xcode := filepath.Join(root, "CommandLineTools"), filepath.Join(root, "Xcode.app/Contents/Developer")
	probe := ToolProbe{developer: func() string { return xcodeDeveloper(commandLine, xcode) }}
	tools := ToolCheck{Names: []string{"xcodebuild", "xcrun"}}
	job := map[string]string{}
	probe.Activate(job, tools.Names)
	found := probe.Versions(t.Context(), tools)
	if _, ok := found["xcodebuild"]; ok || found["xcrun"] == "" || len(job) != 0 {
		t.Fatalf("without Xcode: found %v, job %v", found, job)
	}
	for _, dir := range []string{commandLine, filepath.Join(xcode, "usr/bin")} {
		if err := os.MkdirAll(dir, 0755); err != nil {
			t.Fatal(err)
		}
	}
	version := func(number string) string {
		t.Helper()
		for file, data := range map[string]string{"usr/bin/xcodebuild": "tool", "../version.plist": number} {
			if err := os.WriteFile(filepath.Join(xcode, file), []byte(data), 0755); err != nil {
				t.Fatal(err)
			}
		}
		return probe.Versions(t.Context(), tools)["xcodebuild"]
	}
	first, second := version("27.3"), version("27.10")
	if first == "" || second == "" || first == second {
		t.Fatalf("Xcode update: %q -> %q", first, second)
	}
	probe.Activate(job, tools.Names)
	if job["DEVELOPER_DIR"] != xcode || probe.PathConflict("/usr/bin", tools.Names) != "" {
		t.Fatalf("job doesn't use the Xcode found: %v", job)
	}
	job["DEVELOPER_DIR"] = "/chosen"
	if probe.Activate(job, tools.Names); job["DEVELOPER_DIR"] != "/chosen" {
		t.Fatal("replaced the job's own choice")
	}
}
