package cli

import (
	"context"
	"encoding/json"
	"net/http"

	"mycelium/internal/myce"
)

func (a CLI) efficiency(ctx context.Context, args []string) error {
	f, auth := a.flags("efficiency")
	project := f.String("project", "", "count named-machine jobs for one project")
	asJSON := f.Bool("json", false, "write JSON")
	if err := parseExactArgs(f, args, 0, "usage: myce efficiency [--project PROJECT] [--json]"); err != nil {
		return err
	}
	c, err := a.connect(*auth)
	if err != nil {
		return err
	}
	defer c.close()
	var report *myce.EfficiencyReport
	if err := c.Call(ctx, http.MethodGet, "/api/efficiency", nil, &report); err != nil {
		return err
	}
	if *asJSON {
		return json.NewEncoder(a.Out).Encode(report)
	}
	return a.lines(report.EfficiencyLines(*project))
}
