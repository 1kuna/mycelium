package install

import (
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

// The v7 cutover build was signed by the linker as "a.out". Installed over
// r6.77's io.github.1kuna.mycelium binary, it would have lost every headless
// Mac's Local Network approval.
func TestKeepSigningIdentifier(t *testing.T) {
	if runtime.GOOS != "darwin" {
		t.Skip("macOS code signing")
	}
	dir := t.TempDir()
	signed := func(name, id string) string {
		p := filepath.Join(dir, name)
		b, err := os.ReadFile("/bin/echo")
		if err != nil {
			t.Fatal(err)
		}
		os.WriteFile(p, b, 0o755)
		if out, err := exec.Command("codesign", "--force", "--sign", "-", "--identifier", id, p).CombinedOutput(); err != nil {
			t.Fatalf("%v: %s", err, out)
		}
		return p
	}
	installed := signed("installed", "io.github.1kuna.mycelium")
	if err := keepSigningIdentifier(installed, signed("same", "io.github.1kuna.mycelium")); err != nil {
		t.Fatal(err)
	}
	if err := keepSigningIdentifier(installed, signed("linker", "a.out")); err == nil || !strings.Contains(err.Error(), `"a.out"`) {
		t.Fatalf("an a.out binary replaced the installed one: %v", err)
	}
	if err := keepSigningIdentifier(filepath.Join(dir, "absent"), signed("first", "a.out")); err != nil {
		t.Fatalf("a first install was refused: %v", err)
	}
}
