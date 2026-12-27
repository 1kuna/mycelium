package pour

import (
	"strings"
	"testing"
	"time"

	"mycelium/v7/contract"
)

func TestMissingToolNamesTheMachines(t *testing.T) {
	t.Parallel()
	w := newWorld(box("b", 8, 64, "linux"), box("a", 8, 64, "linux"), box("mac", 8, 24, "darwin"))
	for i := range w.machines {
		w.machines[i].Inventory.ToolsAsked = []string{"deno"}
	}
	j := work("job", time.Hour, 1, 4, "linux")
	j.v.Variants[0].Tools = []string{"deno"}
	w.submit(j)
	if why := New().Plan(w.snapshot()).Reasons["job"]; why.Code != contract.ReasonCantRunAnywhere || !strings.Contains(why.Detail, "missing tool deno on a, b") {
		t.Fatalf("%s: %s", why.Code, why.Detail)
	}
}
