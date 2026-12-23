package install

import (
	"bytes"
	"context"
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

	// A program cut short has no readable signature. The published build
	// replaces it, and one signed otherwise or itself damaged does not.
	whole, err := os.ReadFile(installed)
	if err != nil {
		t.Fatal(err)
	}
	broken := filepath.Join(dir, "broken")
	os.WriteFile(broken, whole[:len(whole)/3], 0o755)
	os.WriteFile(installed, whole[:len(whole)/2], 0o755)
	for _, c := range []struct {
		from string
		ok   bool
	}{{broken, false}, {filepath.Join(dir, "linker"), false}, {filepath.Join(dir, "same"), true}} {
		next, err := os.ReadFile(c.from)
		if err != nil {
			t.Fatal(err)
		}
		err = Ensure(t.Context(), installed, Build{Version: "dev", SHA256: digest(next),
			Fetch: func(_ context.Context, path string) error { return os.WriteFile(path, next, 0o755) }}, nil)
		if got, _ := os.ReadFile(installed); (err == nil) != c.ok || bytes.Equal(got, next) != c.ok {
			t.Fatalf("replace a damaged program with %s: %v", c.from, err)
		}
	}
}
