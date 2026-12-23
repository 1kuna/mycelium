package runtime

import (
	"os"
	"path/filepath"
	"testing"
)

func TestFreeableCacheLeavesMappedAndUnwrittenPages(t *testing.T) {
	group := t.TempDir()
	stat := "anon 900\nfile 760\nshmem 60\nfile_mapped 100\nfile_dirty 20\nfile_writeback 30\ninactive_file 400\nactive_file 300\n"
	if err := os.WriteFile(filepath.Join(group, "memory.stat"), []byte(stat), 0o600); err != nil {
		t.Fatal(err)
	}
	if got := freeableCache(group); got != 550 {
		t.Fatalf("%d bytes, want the 700 of file cache less 150 mapped or unwritten", got)
	}
}
