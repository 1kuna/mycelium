package placement_test

import (
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

// TestCensus keeps testdata/census.tsv honest: every predicate in main that
// vetoes or orders a start, release or stop has a row with a known status,
// and every ported or partial row names a test that exists here.
func TestCensus(t *testing.T) {
	data, err := os.ReadFile(filepath.Join("testdata", "census.tsv"))
	if err != nil {
		t.Fatal(err)
	}
	tests := map[string]bool{}
	files, _ := filepath.Glob("*_test.go")
	for _, f := range files {
		src, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		for _, m := range regexp.MustCompile(`(?m)^func (Test\w+)\(`).FindAllStringSubmatch(string(src), -1) {
			tests[m[1]] = true
		}
	}
	counts := map[string]int{}
	lines := strings.Split(strings.TrimSpace(string(data)), "\n")
	for i, line := range lines[1:] {
		f := strings.Split(line, "\t")
		if len(f) == 7 {
			f = append(f, "") // An empty note.
		}
		if len(f) != 8 {
			t.Fatalf("row %d has %d fields: %q", i+2, len(f), line)
		}
		status := f[6]
		counts[status]++
		switch status {
		case "ported", "partial":
			name, _, _ := strings.Cut(f[5], "/")
			if !tests[name] {
				t.Errorf("%s names test %q, which doesn't exist", f[0], f[5])
			}
		case "missing", "dropped", "proposed drop":
			if status != "missing" && f[7] == "" {
				t.Errorf("%s is %s without a reason", f[0], status)
			}
		default:
			t.Errorf("%s has unknown status %q", f[0], status)
		}
	}
	t.Logf("census: %v", counts)
}
