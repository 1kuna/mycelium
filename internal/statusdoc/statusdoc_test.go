package statusdoc

import (
	"strings"
	"testing"
)

func TestStatusFieldInventory(t *testing.T) {
	inventory := Fields()
	if inventory != Fields() {
		t.Fatal("status inventory output differs between calls")
	}
	for _, typeName := range []string{"CompactStatus", "Snapshot", "StatusJobsPage"} {
		row := `| <a id="fields-` + strings.ToLower(typeName) + `"></a>**` + typeName + `** | `
		if !strings.Contains(inventory, row) {
			t.Errorf("status inventory does not contain root type %s", typeName)
		}
	}
}
