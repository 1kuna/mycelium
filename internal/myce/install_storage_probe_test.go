package myce

import (
	"context"
	"os"
	"testing"
)

func TestInstallStoragePreflightReusesProbeFiles(t *testing.T) {
	for _, fixture := range []struct {
		name    string
		mounted bool
	}{
		{name: "local"},
		{name: "mounted", mounted: true},
	} {
		t.Run(fixture.name, func(t *testing.T) {
			mount := t.TempDir()
			c, err := PlanInstall("worker", t.TempDir(), "", mount, "http://queue.invalid", "fixture", Detection{OS: "linux", Platform: "fake"})
			if err != nil {
				t.Fatal(err)
			}
			c.AllowDeviceless = true
			c.RequireMountedNAS = fixture.mounted
			command := func(context.Context, string, ...string) ([]byte, error) {
				return []byte("fixture " + mount + " nfs rw 0 0\n"), nil
			}
			preflight := func() {
				t.Helper()
				if _, err := prepareInstallStorage(t.Context(), c, command, installStorageWrite, nil); err != nil {
					t.Fatal(err)
				}
			}
			preflight()
			files := map[string]os.FileInfo{}
			for _, root := range []string{c.Checkpoints, c.ModelRoot, c.EnvironmentRoot} {
				probe := storageProbePath(root, ".myce-install-probe-", "install")
				for _, path := range []string{root, probe, probe + ".rename"} {
					info, err := os.Stat(path)
					if err != nil {
						t.Errorf("first preflight did not retain %s: %v", path, err)
						continue
					}
					files[path] = info
				}
			}
			preflight()
			for path, before := range files {
				after, err := os.Stat(path)
				if err != nil || !os.SameFile(before, after) {
					t.Errorf("repeated preflight did not reuse %s: %v", path, err)
				}
			}
		})
	}
}
