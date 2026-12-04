package placement_test

import (
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

// TestCensus keeps testdata/census.tsv honest: it is the list of the old
// scheduler's rules that veto or order a start, release or stop, each
// ported, replaced by a property (MY-71), dropped with its reason, or left to
// the milestone-3 adapter as a queue fact. A ported or replaced rule names a
// test that exists here.
func TestCensus(t *testing.T) {
	data, err := os.ReadFile(filepath.Join("testdata", "census.tsv"))
	if err != nil {
		t.Fatal(err)
	}
	tests := map[string]bool{}
	files, _ := filepath.Glob("*_test.go")
	queueFiles, _ := filepath.Glob("../myce/*_test.go")
	files = append(files, queueFiles...)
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
			f = append(f, "") // A row with no reason ends at its test.
		}
		if len(f) != 8 {
			t.Fatalf("row %d has %d fields: %q", i+2, len(f), line)
		}
		outcome := f[4]
		counts[outcome]++
		switch outcome {
		case "ported", "replaced":
			name, _, _ := strings.Cut(f[6], "/")
			if !tests[name] {
				t.Errorf("%s names test %q, which doesn't exist", f[0], f[6])
			}
		case "dropped", "adapter":
			if f[7] == "" {
				t.Errorf("%s is %s without a reason", f[0], outcome)
			}
		default:
			t.Errorf("%s has unknown outcome %q", f[0], outcome)
		}
	}
	t.Logf("census: %v", counts)
}
