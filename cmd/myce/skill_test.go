package main

import (
	"encoding/json"
	"io"
	"maps"
	"mycelium/internal/myce"
	"mycelium/internal/skillbundle"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

func TestSkillVersionAndReleaseCommandsDoNotRefresh(t *testing.T) {
	if command := os.Getenv("MYCE_TEST_SKILL_READ_ONLY_COMMAND"); command != "" {
		if err := os.Setenv("HOME", os.Getenv("MYCE_TEST_VERSION_HOME")); err != nil {
			t.Fatal(err)
		}
		myce.BuildVersion = "v3.2.0"
		os.Args = append([]string{"myce"}, strings.Fields(command)...)
		main()
		os.Exit(0)
	}
	binary, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	for _, command := range []string{"version --json", "--version --json", "-v --json", "release build-targets", "release targets", "release manifest", "release approve"} {
		t.Run(command, func(t *testing.T) {
			home := t.TempDir()
			t.Setenv("HOME", home)
			t.Setenv("CODEX_HOME", filepath.Join(home, ".codex"))
			t.Setenv("MYCE_TEST_SKILL_READ_ONLY_COMMAND", command)
			t.Setenv("MYCE_TEST_VERSION_HOME", home)
			dir := filepath.Join(home, ".agents", "skills", "mycelium")
			if err := (skillbundle.Installer{Version: "v3.1.0", Out: io.Discard}).Install([]string{dir}, false, false); err != nil {
				t.Fatal(err)
			}
			before := mustReadSkill(t, dir)
			marker, err := os.ReadFile(filepath.Join(dir, skillbundle.MarkerName))
			if err != nil {
				t.Fatal(err)
			}
			output, err := exec.Command(binary, "-test.run=^TestSkillVersionAndReleaseCommandsDoNotRefresh$").CombinedOutput()
			switch command {
			case "release manifest", "release approve":
				// Missing required inputs stop these commands before signing or contacting the queue.
				want := "release directory and signing key required"
				if command == "release approve" {
					want = "release approve requires --release-manifest"
				}
				if err == nil || !strings.Contains(string(output), want) {
					t.Fatalf("expected release validation error: %v: %s", err, output)
				}
			case "release build-targets", "release targets":
				if err != nil || len(output) == 0 {
					t.Fatalf("expected release targets: %v: %s", err, output)
				}
			default:
				var info myce.VersionInfo
				if err != nil || json.Unmarshal(output, &info) != nil || info.Version != "v3.2.0" {
					t.Fatalf("old helper cannot decode candidate version: %v: %s", err, output)
				}
			}
			afterMarker, err := os.ReadFile(filepath.Join(dir, skillbundle.MarkerName))
			if err != nil || string(afterMarker) != string(marker) || !maps.EqualFunc(before, mustReadSkill(t, dir), func(a, b []byte) bool { return string(a) == string(b) }) {
				t.Fatal("command changed installed guide", err)
			}
		})
	}
}

func mustReadSkill(t *testing.T, dir string) map[string][]byte {
	t.Helper()
	files, err := skillbundle.ReadCopy(dir)
	if err != nil {
		t.Fatal(err)
	}
	return files
}
