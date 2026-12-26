//go:build darwin || linux

package env

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"mycelium/v7/contract"
)

func TestPrivatePixiKeepsOriginalLockForCommand(t *testing.T) {
	bin := t.TempDir()
	t.Setenv("PATH", bin+string(os.PathListSeparator)+"/bin")
	const pixi = `#!/bin/sh
set -eu
case "$1" in
install) /bin/mkdir -p .pixi/envs/default/bin ;;
shell-hook) printf '%s\n' '{"environment_variables":{"FIXTURE":"1"}}' ;;
*) exit 2 ;;
esac
`
	if err := os.WriteFile(filepath.Join(bin, "pixi"), []byte(pixi), 0o700); err != nil {
		t.Fatal(err)
	}
	const archive = "https://conda.anaconda.org/conda-forge/noarch/fixture-1-0.conda"
	lock := fmt.Appendf(nil, "version: 7\nenvironments:\n  default:\n    packages:\n      linux-64:\n      - conda: %s\npackages:\n- conda: %s\n  sha256: %s\n", archive, archive, strings.Repeat("a", 64))
	c := New(t.TempDir(), &sweeper{}, &protectedRunner{}).(*Cache)
	act, err := c.Prepare(t.Context(), contract.EnvRequest{
		Recipe: contract.EnvironmentRecipe{
			Backend: "pixi", LockFile: "pixi.lock",
			Files: map[string][]byte{"pixi.toml": []byte("[workspace]"), "pixi.lock": lock},
		},
		PrivateRoot: t.TempDir(), RecordPublicEnvironment: func(string) error { return nil },
	})
	if err != nil {
		t.Fatal(err)
	}
	got, err := os.ReadFile(filepath.Join(act.Dir, "pixi.lock"))
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, lock) {
		t.Fatalf("the command received a changed lock after the archive broker closed:\n%s", got)
	}
}
