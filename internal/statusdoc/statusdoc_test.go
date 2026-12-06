package statusdoc

import (
	"regexp"
	"strings"
	"testing"
)

func TestStatusFields(t *testing.T) {
	got := Fields()
	if got != Fields() {
		t.Fatal("field inventory changed between runs")
	}
	for _, root := range []string{"CompactStatus", "Snapshot", "StatusJobsPage"} {
		if !strings.Contains(got, "**"+root+"**") {
			t.Errorf("missing status root %s", root)
		}
	}
	for _, link := range regexp.MustCompile(`\]\(#(fields-[^)]+)\)`).FindAllStringSubmatch(got, -1) {
		if !strings.Contains(got, `id="`+link[1]+`"`) {
			t.Errorf("missing field anchor %s", link[1])
		}
	}
}
