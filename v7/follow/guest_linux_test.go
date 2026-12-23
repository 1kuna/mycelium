package follow

import (
	"os"
	"testing"
)

// Only what is collected comes back, looking as the job left it.
func TestBring(t *testing.T) {
	work, back := t.TempDir(), t.TempDir()
	write(t, back+"/in.txt", "input")
	write(t, back+"/gone.txt", "stale")
	write(t, back+"/dir/old", "stale")
	write(t, work+"/out.txt", "result")
	write(t, work+"/big.o", "scrap")
	write(t, work+"/in.txt", "changed")
	write(t, work+"/dir/a", "a")
	write(t, work+"/dir/deep/b", "b")
	if err := os.Symlink("/etc/passwd", work+"/link"); err != nil {
		t.Fatal(err)
	}
	if err := bring(work, work, back, []string{"out.txt", "in.txt", "gone.txt", "dir/", "link", "*.none"}); err != nil {
		t.Fatal(err)
	}
	for p, want := range map[string]string{"/out.txt": "result", "/in.txt": "changed", "/dir/a": "a", "/dir/deep/b": "b"} {
		if b, err := os.ReadFile(back + p); err != nil || string(b) != want {
			t.Errorf("%s: %q, %v", p, b, err)
		}
	}
	for _, p := range []string{"/gone.txt", "/dir/old", "/big.o"} {
		if _, err := os.Lstat(back + p); err == nil {
			t.Errorf("%s is there", p)
		}
	}
	if l, err := os.Readlink(back + "/link"); err != nil || l != "/etc/passwd" {
		t.Errorf("a link must stay one, so the worker refuses it: %q, %v", l, err)
	}
	write(t, work+"/Out.txt", "other") // this disk tells them apart, so both come
	if err := bring(work, work, back, []string{"*.txt"}); err != nil {
		t.Fatal(err)
	}
	for p, want := range map[string]string{"/out.txt": "result", "/Out.txt": "other"} {
		if b, err := os.ReadFile(back + p); err != nil || string(b) != want {
			t.Errorf("%s: %q, %v", p, b, err)
		}
	}
}
