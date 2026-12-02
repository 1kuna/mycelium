package release

import (
	"os"
	"os/exec"
	"testing"

	"mycelium/internal/authoring"
)

func TestReleaseBuildEntry(t *testing.T) {
	data, err := os.ReadFile("../../.mycelium/adapter.yaml")
	if err != nil {
		t.Fatal(err)
	}
	a, err := authoring.DecodeAdapter(data)
	if err != nil {
		t.Fatal(err)
	}
	entry, _, err := authoring.SelectEntry(a, "mycelium-release-build")
	if err != nil {
		t.Fatal(err)
	}
	if entry.Source.Git != "HEAD" || len(entry.Targets) == 0 {
		t.Fatal("release source must be committed HEAD on Linux targets")
	}
	// Fake build/signing tools only: no real keychain, key or fleet submission.
	cmd := exec.Command("python3", "../../scripts/release-build-test.py")
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("release entry regressions: %v\n%s", err, out)
	}
}
