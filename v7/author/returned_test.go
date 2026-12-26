package author

import (
	"archive/tar"
	"bytes"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
)

func TestUnpackManyHardLinks(t *testing.T) {
	const child = "MYCE_TEST_UNPACK_HARD_LINKS"
	const links = 256
	if archive := os.Getenv(child); archive != "" {
		out := t.TempDir()
		names, _, err := Unpack(archive, out)
		if err != nil || len(names) != links+1 {
			t.Fatalf("unpacked %d files, want %d: %v", len(names), links+1, err)
		}
		for _, name := range names {
			if data, err := os.ReadFile(filepath.Join(out, name)); err != nil || string(data) != "result" {
				t.Fatalf("%s: %q, %v", name, data, err)
			}
		}
		return
	}
	var data bytes.Buffer
	tw := tar.NewWriter(&data)
	if err := tw.WriteHeader(&tar.Header{Name: "output", Mode: 0644, Size: 6}); err != nil {
		t.Fatal(err)
	}
	if _, err := tw.Write([]byte("result")); err != nil {
		t.Fatal(err)
	}
	for i := range links {
		if err := tw.WriteHeader(&tar.Header{Name: fmt.Sprintf("linked-%d", i), Linkname: "output", Typeflag: tar.TypeLink, Mode: 0644}); err != nil {
			t.Fatal(err)
		}
	}
	if err := tw.Close(); err != nil {
		t.Fatal(err)
	}
	archive := filepath.Join(t.TempDir(), WrittenFiles)
	if err := os.WriteFile(archive, data.Bytes(), 0600); err != nil {
		t.Fatal(err)
	}
	// Limit only the child so a failure can't interrupt other Go tests.
	cmd := exec.CommandContext(t.Context(), "sh", "-c", `ulimit -n 64 && exec "$@"`, "sh", os.Args[0], "-test.run=^TestUnpackManyHardLinks$")
	cmd.Env = append(os.Environ(), child+"="+archive)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
}
