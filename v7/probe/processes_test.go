package probe

import (
	"encoding/json"
	"slices"
	"strings"
	"testing"

	"mycelium/v7/contract"
)

func TestOwnerProcessesExcludeAttemptsAndKeepOnlyNamesAndBytes(t *testing.T) {
	raw := []byte(" 12  1  90 /example/Editor App\n 38 12 130 Web Renderer\n 19  1 300 myce\n 21 19 200 Helper\n 37  1 400 Attempt\n 39 37 500 Child\n")
	got := topProcesses(raw, map[int]bool{37: true})
	want := []contract.ProcessMemory{{Name: "Web Renderer", Bytes: 130 * 1024}, {Name: "Editor App", Bytes: 90 * 1024}}
	if !slices.Equal(got, want) {
		t.Errorf("owner processes = %+v, want %+v", got, want)
	}
	data, err := json.Marshal(contract.Sample{LocalProcesses: got})
	if err != nil || strings.Contains(string(data), "Editor") || strings.Contains(string(data), "Renderer") {
		t.Fatalf("check-in sample carries process data: %s (%v)", data, err)
	}
}
